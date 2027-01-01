package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/cliflags"
)

// keygen 生成开发用的业务线密钥对：私钥文件给扮演业务线的工具使用，公钥配置登记到 serve。
func keygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	bl := fs.String("business-line", "demo", "业务线名")
	keyOut := fs.String("key-out", "", "私钥输出路径，默认 <业务线>.key")
	dir := fs.String("businesslines", "businesslines", "业务线配置目录（sources.businesslines）")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("keygen accepts flags only")
	}
	if *bl == "" || *bl == "." || *bl == ".." || strings.TrimSpace(*bl) != *bl ||
		strings.ContainsAny(*bl, "/\\") || strings.IndexFunc(*bl, unicode.IsControl) >= 0 || !filepath.IsLocal(*bl) {
		return errors.New("-business-line must be a single non-empty file name")
	}
	if *keyOut == "" {
		*keyOut = *bl + ".key"
	}
	k, err := auth.GenerateDevKey(*bl, fmt.Sprintf("%s-%s", *bl, time.Now().Format("20060102-150405")))
	if err != nil {
		return err
	}
	priv, err := k.MarshalPEM()
	if err != nil {
		return err
	}
	pub, err := k.Public()
	if err != nil {
		return err
	}
	conf, err := yaml.Marshal(pub)
	if err != nil {
		return err
	}
	cfgPath := filepath.Join(*dir, *bl+".yaml")
	if err := os.MkdirAll(*dir, 0o750); err != nil {
		return errors.New("cannot create -businesslines directory")
	}
	if err := writeKeyPair(*keyOut, cfgPath, priv, conf); err != nil {
		return err
	}
	fmt.Println("已生成私钥和业务线配置。请勿提交私钥或将它部署到 yanshi。")
	return nil
}

// 先独占创建两个输出。文件已存在（包括悬空符号链接）、路径重合或第二项失败时均不可覆盖。
func writeKeyPair(keyPath, cfgPath string, priv, conf []byte) (err error) {
	outputs := []struct {
		path, flag string
		data       []byte
		file       *os.File
		owned      os.FileInfo
	}{
		{path: keyPath, flag: "-key-out", data: priv},
		{path: cfgPath, flag: "-businesslines", data: conf},
	}
	defer func() {
		for _, out := range outputs {
			if out.file != nil {
				if closeErr := out.file.Close(); closeErr != nil && err == nil {
					err = fmt.Errorf("cannot finish %s output", out.flag)
				}
			}
		}
		if err != nil {
			for _, out := range outputs {
				if current, e := os.Lstat(out.path); e == nil && out.owned != nil && os.SameFile(out.owned, current) {
					_ = os.Remove(out.path)
				}
			}
		}
	}()
	for i := range outputs {
		out := &outputs[i]
		out.file, err = os.OpenFile(out.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("%s output already exists", out.flag)
			}
			return fmt.Errorf("cannot create %s output", out.flag)
		}
		out.owned, err = out.file.Stat()
		if err != nil {
			return fmt.Errorf("cannot verify %s output", out.flag)
		}
	}
	for _, out := range outputs {
		if _, err := out.file.Write(out.data); err != nil {
			return fmt.Errorf("cannot write %s output", out.flag)
		}
	}
	return nil
}

// tokenCmd 用业务线私钥签发一个令牌并打印。
func tokenCmd(args []string) error {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	key := cliflags.PrivateString(fs, "key", os.Getenv("YANSHI_KEY"), "业务线私钥文件")
	user := fs.String("user", "", "终端用户；为空时签发服务令牌")
	audience := fs.String("audience", "yanshi", "令牌的 aud")
	ttl := fs.Duration("ttl", time.Hour, "有效期")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *key == "" {
		return errors.New("-key is required")
	}
	k, err := auth.LoadSigningKey(*key)
	if err != nil {
		return err
	}
	t, err := k.Sign(*audience, *user, *ttl, time.Now())
	if err != nil {
		return err
	}
	fmt.Println(t)
	return nil
}
