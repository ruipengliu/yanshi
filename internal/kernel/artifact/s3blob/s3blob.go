// Package s3blob 提供零第三方 SDK 依赖的 S3 兼容对象存储实现（支持 AWS S3、MinIO、Cloudflare R2、Ceph 等）。
package s3blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

const (
	defaultTimeout    = 30 * time.Second
	memSpoolLimit     = 4 << 20 // 4 MiB 以下在内存中计算 SHA-256 与长度，超过后落临时文件避免 OOM
	maxErrorBodyBytes = 4 << 10
)

var (
	errInvalidConfig = tracing.NewError("s3blob_invalid_config", "s3blob: invalid configuration")
	errInvalidKey    = tracing.NewError("s3blob_invalid_key", "s3blob: invalid object key")
	errRequestFailed = tracing.NewError("s3blob_request_failed", "s3blob: remote request failed")
	errAuthFailed    = tracing.NewError("s3blob_auth_failed", "s3blob: remote authentication or authorization failed")
	errRemoteError   = tracing.NewError("s3blob_remote_error", "s3blob: remote storage error")

	safeSegment = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
)

// Config 描述 S3 兼容对象存储连接参数。
type Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	Prefix          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// PathStyle 控制是否使用路径风格寻址（/<bucket>/<key>）；nil 时对非 amazonaws.com 自动启用。
	PathStyle *bool
	Timeout   time.Duration
	Client    *http.Client
	Now       func() time.Time
}

// Store 实现 spi/blob.Store，使用标准库 HTTP 与 AWS SigV4 协议通信。
type Store struct {
	endpoint        *url.URL
	region          string
	bucket          string
	prefix          string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	pathStyle       bool
	client          *http.Client
	now             func() time.Time
}

var (
	_ spiblob.Store  = (*Store)(nil)
	_ spiblob.Prober = (*Store)(nil)
)

// New 校验配置并构造 S3 对象存储客户端。
func New(cfg Config) (*Store, error) {
	rawEndpoint := strings.TrimSpace(cfg.Endpoint)
	u, err := url.Parse(rawEndpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%w: endpoint must be a valid http(s) URL", errInvalidConfig)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("%w: endpoint must not contain query or fragment", errInvalidConfig)
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" || strings.ContainsAny(bucket, "/\\?#@ ") {
		return nil, fmt.Errorf("%w: bucket is required", errInvalidConfig)
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	accessKey := strings.TrimSpace(cfg.AccessKeyID)
	secretKey := strings.TrimSpace(cfg.SecretAccessKey)
	if accessKey == "" || secretKey == "" {
		return nil, fmt.Errorf("%w: access_key_id and secret_access_key are required", errInvalidConfig)
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if prefix != "" {
		if err := validateKey(prefix); err != nil {
			return nil, fmt.Errorf("%w: invalid prefix", errInvalidConfig)
		}
	}

	pathStyle := !strings.HasSuffix(strings.ToLower(u.Hostname()), ".amazonaws.com")
	if cfg.PathStyle != nil {
		pathStyle = *cfg.PathStyle
	}
	client := cfg.Client
	if client == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = defaultTimeout
		}
		client = &http.Client{Timeout: timeout}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	cleanURL := &url.URL{
		Scheme: u.Scheme,
		Host:   u.Host,
		Path:   strings.TrimRight(u.Path, "/"),
	}
	return &Store{
		endpoint:        cleanURL,
		region:          region,
		bucket:          bucket,
		prefix:          prefix,
		accessKeyID:     accessKey,
		secretAccessKey: secretKey,
		sessionToken:    strings.TrimSpace(cfg.SessionToken),
		pathStyle:       pathStyle,
		client:          client,
		now:             nowFn,
	}, nil
}

func validateKey(key string) error {
	if key == "" || len(key) > 256 || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return errInvalidKey
	}
	parts := strings.Split(key, "/")
	if len(parts) > 6 {
		return errInvalidKey
	}
	for _, p := range parts {
		if p == "." || p == ".." || !safeSegment.MatchString(p) {
			return errInvalidKey
		}
	}
	return nil
}

func (s *Store) objectKey(key string) (string, error) {
	if err := validateKey(key); err != nil {
		return "", err
	}
	if s.prefix == "" {
		return key, nil
	}
	return s.prefix + "/" + key, nil
}

func (s *Store) objectURL(objKey string) *url.URL {
	u := *s.endpoint
	if s.pathStyle {
		u.Path = s.endpoint.Path + "/" + s.bucket + "/" + objKey
	} else {
		u.Host = s.bucket + "." + s.endpoint.Host
		u.Path = s.endpoint.Path + "/" + objKey
	}
	return &u
}

func (s *Store) bucketURL() *url.URL {
	u := *s.endpoint
	if s.pathStyle {
		u.Path = s.endpoint.Path + "/" + s.bucket
	} else {
		u.Host = s.bucket + "." + s.endpoint.Host
		if u.Path == "" {
			u.Path = "/"
		}
	}
	return &u
}

// Probe 执行只读 SigV4 HeadBucket，验证 TLS、鉴权与桶可达性，不写入任何对象。
func (s *Store) Probe(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.bucketURL().String(), nil)
	if err != nil {
		return errRequestFailed
	}
	signRequest(req, s.region, s.accessKeyID, s.secretAccessKey, s.sessionToken, sha256Hex(nil), s.now())

	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errRequestFailed
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusNotFound {
		return spiblob.ErrNotFound
	}
	return classifyStatus(resp.StatusCode)
}

func (s *Store) Put(ctx context.Context, key string, r io.Reader) error {
	objKey, err := s.objectKey(key)
	if err != nil {
		return err
	}
	body, contentLen, payloadHash, cleanup, err := spoolForPut(r)
	if err != nil {
		return err
	}
	defer cleanup()

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.objectURL(objKey).String(), body)
	if err != nil {
		return errRequestFailed
	}
	req.ContentLength = contentLen
	req.Header.Set("Content-Type", "application/octet-stream")
	signRequest(req, s.region, s.accessKeyID, s.secretAccessKey, s.sessionToken, payloadHash, s.now())

	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errRequestFailed
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return classifyStatus(resp.StatusCode)
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	objKey, err := s.objectKey(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(objKey).String(), nil)
	if err != nil {
		return nil, errRequestFailed
	}
	signRequest(req, s.region, s.accessKeyID, s.secretAccessKey, s.sessionToken, sha256Hex(nil), s.now())

	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, errRequestFailed
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, spiblob.ErrNotFound
	}
	return nil, classifyStatus(resp.StatusCode)
}

func (s *Store) Copy(ctx context.Context, src, dst string) error {
	srcKey, err := s.objectKey(src)
	if err != nil {
		return err
	}
	dstKey, err := s.objectKey(dst)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.objectURL(dstKey).String(), nil)
	if err != nil {
		return errRequestFailed
	}
	req.Header.Set("X-Amz-Copy-Source", encodeS3Path("/"+s.bucket+"/"+srcKey))
	signRequest(req, s.region, s.accessKeyID, s.secretAccessKey, s.sessionToken, sha256Hex(nil), s.now())

	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errRequestFailed
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusNotFound {
		return spiblob.ErrNotFound
	}
	return classifyStatus(resp.StatusCode)
}

func (s *Store) Delete(ctx context.Context, key string) error {
	objKey, err := s.objectKey(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.objectURL(objKey).String(), nil)
	if err != nil {
		return errRequestFailed
	}
	signRequest(req, s.region, s.accessKeyID, s.secretAccessKey, s.sessionToken, sha256Hex(nil), s.now())

	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errRequestFailed
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return classifyStatus(resp.StatusCode)
}

func classifyStatus(code int) error {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return errAuthFailed
	default:
		return errRemoteError
	}
}

func spoolForPut(r io.Reader) (io.Reader, int64, string, func(), error) {
	noop := func() {}
	if r == nil {
		return http.NoBody, 0, sha256Hex(nil), noop, nil
	}
	hasher := sha256.New()
	var buf bytes.Buffer
	// 先读取最多 memSpoolLimit + 1 字节，小对象全程驻留内存无磁盘开销。
	n, err := io.Copy(&buf, io.TeeReader(io.LimitReader(r, memSpoolLimit+1), hasher))
	if err != nil {
		return nil, 0, "", noop, err
	}
	if n <= memSpoolLimit {
		data := buf.Bytes()
		return bytes.NewReader(data), int64(len(data)), hex.EncodeToString(hasher.Sum(nil)), noop, nil
	}
	f, err := os.CreateTemp("", "yanshi-s3blob-*")
	if err != nil {
		return nil, 0, "", noop, err
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		cleanup()
		return nil, 0, "", noop, err
	}
	rest, err := io.Copy(f, io.TeeReader(r, hasher))
	if err != nil {
		cleanup()
		return nil, 0, "", noop, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, 0, "", noop, err
	}
	return f, n + rest, hex.EncodeToString(hasher.Sum(nil)), cleanup, nil
}
