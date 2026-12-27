package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

// keygen 生成开发用的业务线密钥对：私钥文件给扮演业务线的工具使用，公钥配置登记到 serve。
func keygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	bl := fs.String("business-line", "demo", "业务线名")
	keyOut := fs.String("key-out", "", "私钥输出路径，默认 <业务线>.key")
	dir := fs.String("businesslines", "businesslines", "业务线配置目录（serve -businesslines）")
	if err := parseFlags(fs, args); err != nil {
		return err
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
	for _, p := range []string{*keyOut, cfgPath} {
		if _, err := os.Stat(p); err == nil {
			return fmt.Errorf("%s already exists; refusing to overwrite", p)
		}
	}
	if err := os.MkdirAll(*dir, 0o750); err != nil {
		return err
	}
	if err := os.WriteFile(*keyOut, priv, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(cfgPath, conf, 0o600); err != nil {
		return err
	}
	fmt.Printf("私钥 %s（勿提交、勿部署到 yanshi）\n业务线配置 %s（kid %s）\n", *keyOut, cfgPath, k.KID)
	return nil
}

// tokenCmd 用业务线私钥签发一个令牌并打印。
func tokenCmd(args []string) error {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	key := cli.PrivateString(fs, "key", os.Getenv("YANSHI_KEY"), "业务线私钥文件")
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
