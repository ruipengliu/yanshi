package outbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

type TokenConfig struct {
	ActiveKID    string            `json:"active_kid"`
	Keys         map[string][]byte `json:"keys"`
	PartitionKey []byte            `json:"partition_key"`
}

// TokenCodec 在各网关共享；换 active kid 时保留仍在使用的旧读密钥。
type TokenCodec struct {
	active       string
	keys         map[string]cipher.AEAD
	partitionKey [32]byte
}

// NewTokenCodecFromKeyRing 从 spi/secrets.OutboxKeyRing 构造 TokenCodec；
// 未配置任何密钥时返回 (nil, nil)。
func NewTokenCodecFromKeyRing(ring spisecrets.OutboxKeyRing) (*TokenCodec, error) {
	if ring.ActiveKID == "" && len(ring.Keys) == 0 && len(ring.PartitionKey) == 0 {
		return nil, nil
	}
	return NewTokenCodec(TokenConfig{
		ActiveKID:    ring.ActiveKID,
		Keys:         ring.Keys,
		PartitionKey: ring.PartitionKey,
	})
}

func NewTokenCodec(cfg TokenConfig) (*TokenCodec, error) {
	if len(cfg.PartitionKey) != 32 {
		return nil, errors.New("outbox: partition key must contain 32 bytes")
	}
	c := &TokenCodec{active: cfg.ActiveKID, keys: make(map[string]cipher.AEAD, len(cfg.Keys))}
	copy(c.partitionKey[:], cfg.PartitionKey)
	for kid, key := range cfg.Keys {
		if len(kid) == 0 || len(kid) > 64 || strings.Trim(kid, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != "" ||
			len(key) != 32 || hmac.Equal(key, cfg.PartitionKey) {
			return nil, errors.New("outbox: invalid token key configuration")
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, err
		}
		c.keys[kid] = aead
	}
	if c.keys[c.active] == nil {
		return nil, errors.New("outbox: active token kid is missing")
	}
	return c, nil
}

// Handle 将内部路由映射为业务线内稳定的逻辑身份。分区身份与流世代分别演进。
func (c *TokenCodec) Handle(line string, route int) string {
	mac := hmac.New(sha256.New, c.partitionKey[:])
	data, _ := json.Marshal([]string{"outbox-partition-v2", line, strconv.Itoa(route)})
	mac.Write(data)
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func tokenAAD(kid, handle string, r Request) []byte {
	aad, _ := json.Marshal([]string{"outbox-token-v1", kid, r.BusinessLine, requestFilter(r), handle})
	return aad
}

// Seal 封装存储游标。存储在同一快照中检查其中的 epoch、地板与位置。
// r 须为 Request.Normalize 返回的请求，确保 AAD 使用规范化过滤集。
func (c *TokenCodec) Seal(handle string, r Request, cursor string) string {
	ciphertext := c.keys[c.active].Seal(nil, nil, []byte(cursor), tokenAAD(c.active, handle, r)) //nolint:gosec // G407: cipher.NewGCMWithRandomNonce generates a random nonce when passed nil
	return c.active + "." + base64.RawURLEncoding.EncodeToString(ciphertext)
}

// Open 校验令牌的范围并还原存储游标。r 须为 Request.Normalize 返回的请求。
func (c *TokenCodec) Open(handle string, r Request, token string) (string, error) {
	if len(token) > 8192 {
		return "", ErrCursor
	}
	kid, value, ok := strings.Cut(token, ".")
	aead := c.keys[kid]
	if !ok || aead == nil {
		return "", ErrCursor
	}
	ciphertext, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil {
		return "", ErrCursor
	}
	cursor, err := aead.Open(nil, nil, ciphertext, tokenAAD(kid, handle, r))
	if err != nil || len(cursor) == 0 {
		return "", ErrCursor
	}
	return string(cursor), nil
}
