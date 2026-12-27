package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type fileRequest struct {
	Path     string  `json:"path"`
	Artifact string  `json:"artifact"`
	Content  *string `json:"content"`
}

// 所有文件操作都绑定启动时打开的目录。路径校验只负责调用协议，
// 打开文件及解析符号链接时的目录边界由 os.Root 执行。
type sharedFiles struct {
	root    *os.Root
	gateway *kernel.Client
}

func fileCapabilities(root *os.Root, gateway *kernel.Client) []nodesdk.Capability {
	const pathSchema = `{"type":"object","properties":{"path":{"type":"string","description":"相对于共享目录的路径，根目录为 ."}},"required":["path"]}`
	f := sharedFiles{root, gateway}
	return []nodesdk.Capability{
		{Spec: &v2.CapabilitySpec{Name: "list_files", Description: "列出共享目录中的文件。", InputSchemaJson: pathSchema, Idempotent: true, Risk: v2.Risk_RISK_LOW}, Handler: fileHandler(f.list)},
		{Spec: &v2.CapabilitySpec{Name: "read_file", Description: "读取共享目录中的文本文件（最多 64KB）。", InputSchemaJson: pathSchema, Idempotent: true, Risk: v2.Risk_RISK_LOW}, Handler: fileHandler(f.read)},
		// 上传成功但回执丢失时，再次上传会创建另一个工件。
		{Spec: &v2.CapabilitySpec{Name: "upload_file", Description: "把共享目录中的文件上传为工件，供云端沙箱处理。", InputSchemaJson: pathSchema, Risk: v2.Risk_RISK_LOW}, Handler: fileHandler(f.upload)},
		{Spec: &v2.CapabilitySpec{Name: "save_artifact", Description: "把当前会话的工件保存到共享目录。需要用户审批。",
			InputSchemaJson: `{"type":"object","properties":{"artifact":{"type":"string"},"path":{"type":"string"}},"required":["artifact","path"]}`,
			Risk:            v2.Risk_RISK_HIGH}, Handler: fileHandler(f.download)},
		{Spec: &v2.CapabilitySpec{Name: "write_file", Description: "在共享目录中写入文本文件（覆盖）。需要用户审批。",
			InputSchemaJson: `{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}`,
			Risk:            v2.Risk_RISK_HIGH}, Handler: fileHandler(f.write)},
	}
}

func fileHandler(handle func(context.Context, fileRequest) ([]*v2.ContentBlock, error)) nodesdk.Handler {
	return func(ctx context.Context, raw string) ([]*v2.ContentBlock, error) {
		var in fileRequest
		if json.Unmarshal([]byte(raw), &in) != nil || !filepath.IsLocal(in.Path) || !fs.ValidPath(filepath.ToSlash(in.Path)) {
			return nil, fmt.Errorf("%w: expected a relative path in the shared directory", nodesdk.ErrFailedConfirmed)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return handle(ctx, in)
	}
}

func (f sharedFiles) list(ctx context.Context, in fileRequest) ([]*v2.ContentBlock, error) {
	dir, err := f.root.Open(in.Path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	var b strings.Builder
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, err := dir.ReadDir(128)
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() {
				name += "/"
			}
			if b.Len()+len(name)+1 > nodesdk.ReadLimit {
				return textBlocks(b.String() + "…【目录过大，列表已截断】"), nil
			}
			b.WriteString(name)
			b.WriteByte('\n')
		}
		if errors.Is(err, io.EOF) {
			return textBlocks(b.String()), nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (f sharedFiles) openFile(path string) (*os.File, error) {
	info, err := f.root.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: expected a regular file", nodesdk.ErrFailedConfirmed)
	}
	return f.root.Open(path)
}

func (f sharedFiles) read(_ context.Context, in fileRequest) ([]*v2.ContentBlock, error) {
	file, err := f.openFile(in.Path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, nodesdk.ReadLimit+1))
	if err != nil {
		return nil, err
	}
	body := strings.ToValidUTF8(string(data[:min(len(data), nodesdk.ReadLimit)]), "\uFFFD")
	if len(data) > nodesdk.ReadLimit {
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}
		body += nodesdk.TruncatedNotice(info.Size())
	}
	return textBlocks(body), nil
}

func (f sharedFiles) upload(ctx context.Context, in fileRequest) ([]*v2.ContentBlock, error) {
	file, err := f.openFile(in.Path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	block, err := f.gateway.UploadArtifact(ctx, nodesdk.Invocation(ctx).GetSessionId(), filepath.Base(in.Path), "", file)
	if err != nil {
		return nil, err
	}
	return []*v2.ContentBlock{block}, nil
}

func (f sharedFiles) download(ctx context.Context, in fileRequest) ([]*v2.ContentBlock, error) {
	body, _, err := f.gateway.DownloadArtifact(ctx, nodesdk.Invocation(ctx).GetSessionId(), in.Artifact)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	return f.replace(ctx, in.Path, body)
}

func (f sharedFiles) write(ctx context.Context, in fileRequest) ([]*v2.ContentBlock, error) {
	if in.Content == nil {
		return nil, fmt.Errorf("%w: content is required", nodesdk.ErrFailedConfirmed)
	}
	return f.replace(ctx, in.Path, strings.NewReader(*in.Content))
}

// 在同一目录创建私有文件。读取、完整性核验、同步或关闭失败都不能发布部分内容。
func (f sharedFiles) replace(ctx context.Context, path string, src io.Reader) ([]*v2.ContentBlock, error) {
	dir, err := f.root.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	tmp := ".yanshi-" + rand.Text()
	file, err := dir.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	published := false
	defer func() {
		if !published {
			_ = dir.Remove(tmp)
		}
	}()
	n, err := io.Copy(file, src)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := dir.Rename(tmp, filepath.Base(path)); err != nil {
		return nil, err
	}
	published = true
	return textBlocks(fmt.Sprintf("saved %d bytes to %s", n, path)), nil
}
