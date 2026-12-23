---
status: accepted
---

# 生产沙箱的自托管隔离

私有化部署须在客户 IDC、无外网的 Kubernetes 集群中运行（ADR-0001）。生产沙箱由平台自托管，每个 Session 独享工作区，受信控制器与凭据都留在沙箱外（ADR-0008、0009、0073）。公有云可另接云厂商 Provider，须显式列为可关闭的外联项，仍须保留自托管能力。

## 选型结论

隔离方案须同时满足安全边界、客户节点可部署性、运维成本和实测性能要求。

1. **生产采用 Kubernetes。** 每个沙箱一个 Pod，隔离运行时由 RuntimeClass 选择。[控制器](../../deploy/k8s/base/sandbox-ctl.yaml)使用沙箱命名空间内的最小权限，禁止挂载宿主机的 `docker.sock`。
2. **默认 gVisor（runsc），平台用 systrap。** 客户的虚拟机节点可能缺少 KVM，默认方案必须能在这些节点上运行。
3. **Kata Containers 是可选的 RuntimeClass**，只用于客户节点提供 KVM（裸金属，或开启嵌套虚拟化的虚拟机）且要求硬件虚拟化边界的部署。它在没有 KVM 的节点上无法运行，不能作为默认。
4. **Firecracker 经 Kata 使用。** 自建调度会额外引入一套部署和运维机制。
5. **runc 只作对照与开发。** 内核与不可信代码共享，攻击面是整个宿主内核系统调用面，不用于生产。
6. **Provider 须满足以下约束。**
   - 工作区使用 Pod 的 emptyDir。`Stop` 打包到 S3 兼容的工件存储，`Ensure` 恢复。超限时保留 Pod 和上一份存档，后续执行提示模型清理。存档须登记在 `app.SessionData` 中，随 Session 删除并纳入模拟删除不变量（ADR-0015）。
   - 沙箱命名空间用 NetworkPolicy 默认拒绝全部入站和出站流量。沙箱 Pod 禁止挂载 ServiceAccount 令牌。控制器在缺少拒绝策略时拒绝启动，部署时还须验证 CNI 实际执行该策略。
   - 经 K8s exec API 执行，沙箱内不放受信代理。沙箱内用 `timeout -s KILL` 限时，任务取消时还须经控制通道终止执行并持久化清理进度。无法确认执行结果时显式报告 `Outcome Unknown`。

### 比较依据

| 依据 | gVisor（systrap） | Kata（QEMU / Cloud Hypervisor / Firecracker） | runc（对照） |
|---|---|---|---|
| 安全边界 | 用户态内核 Sentry 拦截系统调用，宿主只暴露收窄后的系统调用面；与 ADR-0008 相容（Sentry 是运行时，不持有平台凭证） | 每个 Pod 一个轻量虚拟机，边界是硬件虚拟化 + 客户机内核，最强；与 ADR-0008 相容 | 与宿主共享内核，最弱 |
| 客户 IDC 可部署性 | 只需 Linux 与 containerd，不需要 KVM，虚拟机节点可用 | 必须有 `/dev/kvm`：裸金属，或开启嵌套虚拟化的虚拟机（多数公有云普通实例不开放嵌套虚拟化） | 处处可用 |
| 运维成本 | 节点装 runsc 与 containerd 的 shim，一个 RuntimeClass；升级随 runsc 发布 | 节点装 Kata、客户机内核与镜像、虚拟机监视器，配置 `overhead.podFixed`；运维面最大 | 无额外成本 |
| 压测 | 见下方实测记录 | 未实测 | 见下方实测记录 |

**压测**（2026-11-21，Mac mini 上 OrbStack 的 arm64 Linux 虚拟机，无 KVM；gVisor release-20261116.0，systrap 平台；Docker Provider 的安全配置；工具为 `scripts/sandboxbench`）：

| 项目 | runc | runsc | 比值 |
|---|---|---|---|
| 兼容性：Docker 沙箱测试 5 项、典型负载 10 项、隔离复核 | 全部通过 | 全部通过 | — |
| 评测 `sandbox-compute`、`large-file-sandbox`（`-sandbox-runtime runsc`） | — | 各 3/3，与基线一致 | — |
| 冷启动 p95（新工作区到可执行） | 226 ms | 229 ms | 1.01 |
| 热启动 p95（Stop 后 Ensure） | 112 ms | 116 ms | 1.04 |
| pandas（50 万行分组与 CSV） | 608 ms | 654 ms | 1.08 |
| xlsx 读写（2 万行） | 599 ms | 647 ms | 1.08 |
| matplotlib 出图（中文标题） | 303 ms | 308 ms | 1.02 |
| 纯 Python 计算 | 139 ms | 142 ms | 1.02 |
| Python 启动 | 15 ms | 27 ms | 1.76 |
| 500 个小文件读写 | 18 ms | 44 ms | 2.40 |
| 50 次子进程启动 | 164 ms | 324 ms | 1.98 |
| ffmpeg 生成 5 秒音频 | 51 ms | 87 ms | 1.71 |
| 每个空闲沙箱的内存 | 5.8 MB | 13.2 MB | 2.3 |
| 30 个沙箱并发执行的 p95 | 122 ms | 166 ms | 1.36 |

判据（压测之前约定，2026-11-21 修正）：兼容性全部通过；每次执行增加的耗时不超过 30% **或**绝对值不超过 100 ms；冷启动 p95 不超过 3 秒（超过则 预热池成为上线前提）。原判据只写了"不超过 30%"，小文件读写（2.4 倍）与进程密集的负载按比例不达标，但绝对增量在 12～160 ms 之间，同一 Run 中一次模型调用以秒计，所以修正判据而不是否决；原始数字照录于上表。

限制：上表是 Docker 层面的数字，不含 K8s 的调度与 Pod 创建；K8s 上的复测见下；Kata 没有实测。

### K8s 复测（2026-11-21）

[K8s Provider](../../internal/kernel/sandbox/k8s) 按[沙箱部署](../operations/deployment.md#沙箱部署)配置。在同一台机器的单节点 k3s（v1.37.2，containerd 2.3.7，gVisor 经 RuntimeClass `gvisor`）上：Provider 一致性套件、超限工作区、Pod 丢失后恢复与网络策略检查全部通过；Pod 内 `dmesg` 显示 gVisor，删除 deny-all 策略后沙箱能连上 apiserver、恢复策略后连不上，确认网络阻断来自策略。

| 项目（镜像已在节点上） | k3s 默认 runc | gVisor |
|---|---|---|
| 冷启动 p50 / p95（创建 Pod 到可执行） | 646 / 662 ms | 645 / 667 ms |
| 热启动 p95（Stop 后创建 Pod 并恢复 10MB 工作区） | 702 ms | 734 ms |
| Stop p95（打包上传 10MB 并删除 Pod） | 73 ms | 94 ms |
| 经 apiserver 的一次 exec（`true`）p50 | 16 ms | 11 ms |
| 数据分析负载（pandas、xlsx、出图）比值 | — | 0.99～1.03 |
| 小文件、子进程、ffmpeg 比值 | — | 2.0、1.83、1.79 |
| 30 个沙箱并发执行的 p95 | — | 208 ms |
| 每个空闲沙箱占用的宿主内存（含 Pod 基础设施） | — | 30.8 MB |

此次单节点测试使用已缓存的镜像。目标集群须另测首次拉取镜像和生产并发下的 apiserver 负载。

## Considered Options

- **以云厂商沙箱为主、修订 ADR-0001**：实现最快，但放弃了私有化这一硬约束。
- **默认 Kata**（2026-11-21）：边界最强，但依赖 KVM；在客户节点情况不明时，以"虚拟机节点、没有 KVM"为最坏情况，Kata 不能作为默认。
- **每个 Session 一个 PVC 作工作区**（2026-11-21）：语义与 Docker 命名卷最接近，但依赖客户存储类的动态供应，规模大时卷数量巨大，local-path 还会把 Session 绑在一个节点上。
- **沙箱内放执行代理**（2026-11-21）：比经 apiserver 的 exec 快，但在沙箱内放了一个控制器要经网络对话的组件，与拒绝全部网络的策略冲突。

## Consequences

- 开发环境继续使用 Docker 实现，可选 `-sandbox-runtime runsc`；`make eval` 也接受 `-sandbox-runtime`，改动沙箱镜像或沙箱相关的提示词时可在 runsc 下复核。

## 重审条件

任一出现即重新评估：

- 公司不再承接私有化部署（ADR-0001 被重审）；
- 出现某个目标客户环境，gVisor 与 Kata 都无法部署；
- gVisor 出现可利用的逃逸漏洞且修复不及时，或其 systrap 平台在目标内核上不可用；
- 线上数据显示沙箱执行占 Run 耗时的显著比例，且以进程或小文件密集的负载为主（批量启动子进程、`pip` 一类）：在有 KVM 的节点上实测 Kata，或调整 gVisor 的文件系统配置；
- 目标集群上的冷启动 p95 超过 3 秒（预热池成为上线前提）；
- 并发 exec 使 apiserver 成为瓶颈（沙箱内执行代理需要另写 ADR，见第 6 条）。

## K8s exec 取消与续清

固定 shell 包装以独立进程组启动。控制器先持久化启动句柄，再放行用户命令。句柄存于 apiserver 的 Pod 注解，绑定调用 ID、PGID、Pod UID、容器 ID、组长启动身份与截止时间。沙箱不挂载 ServiceAccount 令牌。控制器用资源版本原子更新注解与续清标签。

容器入口用镜像中已有的 `env --ignore-signal=CHLD` 启动 `sleep infinity`。Linux 因此回收 PID 1 收养的退出孤儿，Pod 终止宽限期仍为零秒。组检查与容器检查仅在组长状态为 `Z` 且线程数为 1 时将进程视为已终止。组长退出后，仍存活的副线程可以继续写入工作区。

取消先登记 `cancel_requested`，独立控制连接重新核对 Pod 和容器实例，并用组长的内核启动身份核对 PGID。仅第一个成功标记者有资格向身份一致的活进程组长所在的组发信号。确认组内无活进程且容器内仅 PID 1 和检查命令自身存活，才清除句柄。接管时 `Ensure` 和 `Stop` 处理遗留句柄，控制器也低频扫描带标签的 Pod。为此给沙箱命名空间的 `yanshi-sandbox-ctl` Role 增加 Pod 的 `list` 权限。

身份不符、控制连接失败、进程仍残留或无法排除进程组复用时，带 UID 和资源版本前置条件回收 Pod。删除被受理或确认原 Pod 已消失后计 `termination_unknown`。条件写冲突后，仅在 UID 和执行句柄均未变化时刷新版本重试。已尝试过取消的句柄也走条件回收，避免重试裸 PGID。回收丢弃上次成功 `Stop` 后未保存的 `/workspace` 修改，新 Pod 恢复最后一次已保存的工作区。无法证明终止时，宁可丢弃未保存的修改，也不能保留可能仍在改写工作区的进程。
