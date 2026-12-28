package deploytest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

type labelSelector struct {
	Labels map[string]string `yaml:"matchLabels"`
}

type inboundRule struct {
	From []struct {
		Namespace *labelSelector `yaml:"namespaceSelector"`
		Pod       *labelSelector `yaml:"podSelector"`
	}
	Ports []struct{ Port int }
}

type deploymentObject struct {
	Kind     string
	Metadata struct{ Name string }
	Spec     struct {
		PodSelector labelSelector `yaml:"podSelector"`
		Ingress     []inboundRule
		Template    struct {
			Spec struct {
				Token           *bool  `yaml:"automountServiceAccountToken"`
				ServiceAccount  string `yaml:"serviceAccountName"`
				SecurityContext *struct {
					RunAsNonRoot   *bool `yaml:"runAsNonRoot"`
					SeccompProfile *struct {
						Type string `yaml:"type"`
					} `yaml:"seccompProfile"`
				} `yaml:"securityContext"`
				Containers []struct {
					Args            []string `yaml:"args"`
					SecurityContext *struct {
						AllowPrivilegeEscalation *bool `yaml:"allowPrivilegeEscalation"`
						ReadOnlyRootFilesystem   *bool `yaml:"readOnlyRootFilesystem"`
						Capabilities             *struct {
							Drop []string `yaml:"drop"`
						} `yaml:"capabilities"`
					} `yaml:"securityContext"`
				} `yaml:"containers"`
			}
		}
	}
}

// 使用渲染结果核对角色权限。只读仓库的示例清单，不连接集群或输出 Secret。
func TestKustomizeRoleBoundaries(t *testing.T) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("需要 kubectl kustomize")
	}
	raw, err := exec.Command("kubectl", "kustomize", "../../../deploy/k8s/overlays/example").Output()
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var workloads int
	var inbound []string
	for {
		var obj deploymentObject
		if err := dec.Decode(&obj); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		switch obj.Kind {
		case "Job", "Deployment":
			workloads++
			name := obj.Metadata.Name
			pod := obj.Spec.Template.Spec
			wantSA := ""
			switch name {
			case "yanshi-sandbox-ctl":
				wantSA = "yanshi-sandbox-ctl"
			case "yanshi-janitor":
				wantSA = "yanshi-janitor"
			}
			needAPI := wantSA != ""
			if (pod.Token == nil || *pod.Token) != needAPI || pod.ServiceAccount != wantSA {
				t.Errorf("%s 的 Kubernetes API 身份 (%q) 与职责不符 (want %q)", name, pod.ServiceAccount, wantSA)
			}
			if pod.SecurityContext == nil || pod.SecurityContext.RunAsNonRoot == nil || !*pod.SecurityContext.RunAsNonRoot ||
				pod.SecurityContext.SeccompProfile == nil || pod.SecurityContext.SeccompProfile.Type != "RuntimeDefault" {
				t.Errorf("%s 缺少 PodSecurity restricted Pod 安全上下文", name)
			}
			for _, c := range pod.Containers {
				sc := c.SecurityContext
				if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
					sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem ||
					sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, "ALL") {
					t.Errorf("%s 容器缺少 PodSecurity restricted 安全上下文", name)
				}
				hasModelConc := slices.ContainsFunc(c.Args, func(a string) bool { return len(a) >= 18 && a[:18] == "-model-concurrency" })
				hasModelRPS := slices.ContainsFunc(c.Args, func(a string) bool { return len(a) >= 10 && a[:10] == "-model-rps" })
				switch name {
				case "yanshi-gateway":
					if !hasModelConc || !hasModelRPS {
						t.Errorf("yanshi-gateway 缺少模型限流参数: %v", c.Args)
					}
				case "yanshi-worker", "yanshi-worker-bg":
					if hasModelConc || hasModelRPS {
						t.Errorf("%s 不应配置模型限流参数: %v", name, c.Args)
					}
				}
			}
		case "NetworkPolicy":
			target := obj.Spec.PodSelector.Labels
			if target["app.kubernetes.io/name"] != "yanshi" {
				t.Errorf("%s 未限定单元内的服务", obj.Metadata.Name)
			}
			for _, rule := range obj.Spec.Ingress {
				if len(rule.From) == 0 || len(rule.Ports) == 0 {
					t.Fatal("入站策略未限定来源或端口")
				}
				for _, source := range rule.From {
					origin := ""
					switch {
					case source.Namespace != nil:
						origin = source.Namespace.Labels["kubernetes.io/metadata.name"]
					case source.Pod != nil && source.Pod.Labels["app.kubernetes.io/name"] == "yanshi":
						origin = "same-cell"
					}
					for _, p := range rule.Ports {
						inbound = append(inbound, fmt.Sprintf("%s->%s:%d", origin, target["app.kubernetes.io/component"], p.Port))
					}
				}
			}
		}
	}
	slices.Sort(inbound)
	if workloads != 7 || !slices.Equal(inbound, []string{"ingress-nginx->gateway:8080", "monitoring->:7070", "same-cell->:7070", "same-cell->adapter:8081"}) {
		t.Errorf("工作负载数 %d，入站规则 %v", workloads, inbound)
	}
}
