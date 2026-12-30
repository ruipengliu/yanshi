package k8s

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	annoExec  = "yanshi.io/active-exec"
	labelExec = "yanshi.io/exec-active"

	gateByte         = 'G'
	gateWait         = 10 * time.Second
	controlWait      = 5 * time.Second
	podWriteAttempts = 4
)

var errExecChanged = errors.New("k8s: pod exec handle changed")

// StartTime 是内核给组长分配的启动时钟刻度。StartID 区分同一调用的不同握手。
type execHandle struct {
	ExecID          string    `json:"exec_id"`
	PGID            int       `json:"pgid"`
	PodUID          string    `json:"pod_uid"`
	ContainerID     string    `json:"container_id"`
	Deadline        time.Time `json:"deadline"`
	StartID         string    `json:"start_id"`
	StartTime       uint64    `json:"start_time"`
	CancelRequested bool      `json:"cancel_requested,omitempty"`
}

func (p *Provider) now() time.Time {
	if p.Clock != nil {
		return p.Clock.Now()
	}
	return clock.Real{}.Now()
}

func containerID(po *pod) string {
	if running(po) {
		for _, c := range po.Status.ContainerStatuses {
			if c.Name == container {
				return c.ID
			}
		}
	}
	return ""
}

// procStat 去掉包含任意字符的 comm 字段。剩余字段从 state（字段 3）开始。
const procStat = `
proc_stat() {
	IFS= read -r stat < "$1" || return 1
	case "$stat" in *") "*) ;; *) return 1 ;; esac
	case $- in *f*) restore_glob= ;; *) restore_glob=1; set -f ;; esac
	set -- ${stat##*) }
	[ -z "$restore_glob" ] || set +f
	[ "$#" -ge 20 ] || return 1
	state=$1 pgrp=$3 sid=$4 threads=${18} start=${20}
}

# 组长可以先退出，此时 Z 不代表线程组已经停止。
is_zombie() {
	[ "$state" = Z ] && [ "$threads" = 1 ]
}
`

// gateRead 只读取一个字节，避免 shell read 超前读走用户 stdin。握手超时仅杀 dd。
const gateRead = `
[ "$(timeout --foreground -s KILL "$1" dd bs=1 count=1 status=none)" = G ] || exit 1
shift
`

// 用非作业控制的 shell 启动子进程，使 setsid 无需 fork。由 shell 的 wait 保留 128+信号的退出语义。
const startExec = `
set +m
exec 3<&0
setsid sh "$@" <&3 3<&- &
wait "$!" 2>/dev/null
`

// setsid 后由组长 exec timeout。GNU timeout 即使尝试 setpgid，也始终留在这个新会话的组内。
const launchExec = procStat + `
set -f
proc_stat "/proc/$$/stat" && [ "$pgrp" = "$$" ] && [ "$sid" = "$$" ] || exit 1
printf '%s %s %s\n' "$1" "$$" "$start" >&2
shift
` + gateRead + `
cd "$1" || exit 1
shift
exec timeout -s KILL "$@"
`

// 信号 0 也会报告僵尸。有僵尸时再次观察 /proc，允许已看到的僵尸消失，拒绝出现新身份。
// 这样扫描期间已退出进程派生的新活进程不会被错过。组检查和命名空间检查共用该证据。
const idleCheck = procStat + `
scan_idle() {
	zombies=
	[ -r /proc/1/stat ] && [ -r "/proc/$$/stat" ] || return 1
	for entry in /proc/[0-9]*; do
		proc_stat "$entry/stat" 2>/dev/null || return 1
		case "$entry" in
			/proc/1|"/proc/$$") [ "$pgrp" != "${1:-}" ] || return 1 ;;
			*)
				is_zombie || return 1
				zombies="$zombies $entry:$start"
				;;
		esac
	done
}

idle() {
	scan_idle "$@" || return 1
	if [ -n "$zombies" ]; then
		previous_zombies="$zombies "
		scan_idle "$@" || return 1
		for zombie in $zombies; do
			case "$previous_zombies" in *" $zombie "*) ;; *) return 1 ;; esac
		done
	else
		! kill -0 -1 2>/dev/null && { [ -z "${1:-}" ] || ! kill -0 "-$1" 2>/dev/null; }
	fi
}
`

const controlExec = idleCheck + `
printf 'control\n' >&2
` + gateRead + `
target=$1
expected_start=$2
if [ -n "$expected_start" ]; then
	if proc_stat "/proc/$target/stat" 2>/dev/null; then
		[ "$pgrp" = "$target" ] && [ "$sid" = "$target" ] && [ "$start" = "$expected_start" ] || exit 1
		is_zombie || kill -KILL "-$target" || exit 1
	elif [ -d "/proc/$target" ]; then
		exit 1
	fi
fi
# 组长消失或成为僵尸时只做复查。有活进程时无法证明终止，不再对数字 PGID 发信号。
for pass in 1 2 3 4 5; do
	if idle "$target"; then exit 0; fi
	sleep 0.05
done
exit 1
`

func launchArgs(startID string, timeout time.Duration, argv []string) []string {
	return append([]string{"sh", "-c", startExec, "yanshi-start", "-c", launchExec, "yanshi-exec", startID,
		durationSeconds(gateWait), sandbox.Workspace, durationSeconds(timeout)}, argv...)
}

func durationSeconds(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', 9, 64)
}

func identityFromGate(line, startID string) (int, uint64, error) {
	f := strings.Fields(line)
	if len(f) == 3 && f[0] == startID {
		pgid, pgerr := strconv.ParseInt(f[1], 10, 32)
		start, sterr := strconv.ParseUint(f[2], 10, 64)
		if pgerr == nil && pgid > 1 && sterr == nil && start != 0 {
			return int(pgid), start, nil
		}
	}
	return 0, 0, errors.New("k8s: invalid exec startup identity")
}

func (p *Provider) Exec(ctx context.Context, id string, req sandbox.ExecRequest) (*sandbox.ExecResult, error) {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = sandbox.DefaultExecTimeout
	}
	name := podName(id)
	po, err := p.prepareExec(ctx, name)
	if err != nil {
		return nil, err
	}
	startID := rand.Text()
	callID := sandbox.CallID(ctx)
	if callID == "" {
		callID = startID // 直接调用 Provider 时也为这次调用分配唯一标识。
	}
	var raw string
	var persisted *pod
	var launchedAt time.Time
	prepare := func(gctx context.Context, line string) error {
		pgid, start, err := identityFromGate(line, startID)
		if err != nil {
			return err
		}
		h := execHandle{ExecID: callID, PGID: pgid, PodUID: po.Metadata.UID, ContainerID: containerID(po),
			StartID: startID, StartTime: start, Deadline: p.now().Add(timeout + 2*gateWait)}
		raw = encodeHandle(h)
		updated, err := p.setExec(gctx, po, raw)
		if err != nil {
			return err
		}
		persisted = updated
		if updated.Metadata.UID != h.PodUID || containerID(updated) != h.ContainerID {
			return errors.New("k8s: gate pod identity changed")
		}
		launchedAt = p.now()
		return nil
	}

	cctx, cancel := context.WithTimeout(ctx, timeout+2*gateWait)
	defer cancel()
	stdout := &sandbox.LimitedBuffer{Max: sandbox.OutputLimit}
	stderr := &sandbox.LimitedBuffer{Max: sandbox.OutputLimit}
	code, runErr := p.Client.execStream(cctx, name, container, launchArgs(startID, timeout, req.Argv),
		bytes.NewReader(req.Stdin), stdout, stderr, prepare)
	elapsed := p.now().Sub(launchedAt)
	if cctx.Err() != nil {
		runErr = cctx.Err()
	}
	var reclaimed bool
	if raw != "" {
		// 原连接的取消不能传递给独立控制连接，也要为条件删除留出时间。
		fctx, finish := context.WithTimeout(context.WithoutCancel(ctx), 3*controlWait)
		defer finish()
		var finishErr error
		reclaimed, finishErr = p.finishExec(fctx, po, persisted, raw, runErr != nil)
		runErr = errors.Join(runErr, finishErr)
	}
	if runErr != nil {
		return nil, runErr
	}
	res := &sandbox.ExecResult{
		ExitCode: code, Stdout: stdout.Bytes(), Stderr: stderr.Bytes(),
		StdoutTruncated: stdout.Truncated, StderrTruncated: stderr.Truncated,
		TimedOut: code == 137 && elapsed >= timeout-time.Second,
	}
	if reclaimed {
		res.Stderr = append(res.Stderr, "\n[sandbox] 沙箱已因无法确认残留进程终止而回收，未保存的 /workspace 改动丢失。\n"...)
	}
	p.noteOversize(id, res)
	return res, nil
}

// 上一版本的 Pod 也可能有脱离 exec 的进程。先验证命名空间为空，避免旧进程干扰启动握手。
func (p *Provider) prepareExec(ctx context.Context, name string) (*pod, error) {
	ctx, cancel := context.WithTimeout(ctx, controlWait)
	defer cancel()
	po, err := p.get(ctx, name)
	if err != nil {
		return nil, err
	}
	if po == nil || po.Metadata.UID == "" || po.Metadata.ResourceVersion == "" ||
		po.Metadata.DeletionTimestamp != nil || containerID(po) == "" ||
		po.Metadata.Annotations[annoRestored] != "true" || po.Metadata.Annotations[annoExec] != "" {
		return nil, errors.New("k8s: pod is not ready for exec")
	}
	code, err := p.Client.exec(ctx, name, container, []string{"sh", "-c", idleCheck + "\nidle"}, nil, io.Discard, io.Discard)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || code != 0 {
		rctx, finish := context.WithTimeout(context.WithoutCancel(ctx), controlWait)
		defer finish()
		return nil, errors.Join(errors.New("k8s: cannot verify idle pod before exec"), p.reclaim(rctx, po))
	}
	return po, nil
}

func encodeHandle(h execHandle) string {
	b, _ := json.Marshal(h) // 字段仅包含标量和合法的时钟时间。
	return string(b)
}

func decodeHandle(raw string) (execHandle, bool) {
	var h execHandle
	err := json.Unmarshal([]byte(raw), &h)
	return h, err == nil && h.ExecID != "" && h.PGID > 1 && h.PGID <= 1<<31-1 && h.StartID != "" && h.StartTime != 0 &&
		h.PodUID != "" && h.ContainerID != "" && !h.Deadline.IsZero()
}

// setExec 改句柄和索引必须是同一次版本条件写；Pod 替换、并发启动和清理均使旧写失效。
func (p *Provider) setExec(ctx context.Context, po *pod, raw string) (*pod, error) {
	var annotation, label any
	if raw != "" {
		annotation, label = raw, "true"
	}
	patch := map[string]any{"metadata": map[string]any{
		"uid": po.Metadata.UID, "resourceVersion": po.Metadata.ResourceVersion,
		"annotations": map[string]any{annoExec: annotation},
		"labels":      map[string]any{labelExec: label},
	}}
	var updated pod
	err := p.Client.do(ctx, "PATCH", p.Client.nsPath("pods/"+url.PathEscape(po.Metadata.Name)), "application/merge-patch+json", patch, &updated)
	if err == nil && (updated.Metadata.UID != po.Metadata.UID || updated.Metadata.Annotations[annoExec] != raw ||
		(raw != "") != (updated.Metadata.Labels[labelExec] == "true")) {
		return nil, errors.New("k8s: exec handle patch was not applied as requested")
	}
	return &updated, err
}

func (p *Provider) finishExec(ctx context.Context, original, persisted *pod, raw string, interrupted bool) (bool, error) {
	po, err := p.get(ctx, original.Metadata.Name)
	if err != nil {
		// 无法刷新身份时只用已确认写入的版本请求回收。失败后保留句柄供续清。
		if persisted != nil {
			reclaimErr := p.reclaim(ctx, persisted)
			return reclaimErr == nil, errors.Join(err, reclaimErr)
		}
		return false, err
	}
	if (po == nil || po.Metadata.UID != original.Metadata.UID) && persisted != nil {
		// 同名替换后只能请求回收原 Pod，条件删除保护新 UID。
		err := p.reclaim(ctx, persisted)
		return err == nil, err
	}
	if po == nil || po.Metadata.UID != original.Metadata.UID || po.Metadata.Annotations[annoExec] != raw {
		// 原句柄已结清，或已被续清器接管。此时当前名称可能属于另一个执行。
		return false, nil
	}
	if interrupted {
		return p.recoverExec(ctx, po)
	}
	h, _ := decodeHandle(raw)
	if p.control(ctx, po, h, false) {
		_, err := p.updateObservedExec(ctx, po, "")
		return false, err
	}
	err = p.reclaim(ctx, po)
	return err == nil, err
}

// recoverExec 的第一个取消者独占发信号的资格。已标记的句柄可能已经发过信号，接手时直接回收。
func (p *Provider) recoverExec(ctx context.Context, po *pod) (bool, error) {
	h, valid := decodeHandle(po.Metadata.Annotations[annoExec])
	if valid && !h.CancelRequested {
		h.CancelRequested = true
		marked, err := p.updateObservedExec(ctx, po, encodeHandle(h))
		if err != nil {
			if isStatus(err, 409) || errors.Is(err, errExecChanged) {
				return false, err
			}
			return false, errors.Join(err, p.reclaim(ctx, po))
		}
		if marked == nil {
			metrics.SandboxTerminationUnknown.WithLabelValues().Inc()
			return true, nil
		}
		po = marked
		if p.control(ctx, po, h, true) {
			_, err := p.updateObservedExec(ctx, po, "")
			return false, err
		}
	}
	err := p.reclaim(ctx, po)
	return err == nil, err
}

func (p *Provider) control(ctx context.Context, po *pod, h execHandle, kill bool) bool {
	if po.Metadata.UID != h.PodUID || containerID(po) != h.ContainerID || po.Metadata.DeletionTimestamp != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, controlWait)
	defer cancel()
	start := p.now()
	expected := ""
	if kill {
		expected = strconv.FormatUint(h.StartTime, 10)
	}
	argv := []string{"sh", "-c", controlExec, "yanshi-control", durationSeconds(gateWait), strconv.Itoa(h.PGID), expected}
	code, err := p.Client.execStream(ctx, po.Metadata.Name, container, argv, nil, io.Discard, io.Discard,
		func(gctx context.Context, line string) error {
			// 标记到建连之间 Pod 可能被同名替换。脚本已经在目标容器内等待，复查后才发放行字节。
			current, err := p.get(gctx, po.Metadata.Name)
			if err != nil {
				return err
			}
			if line != "control" || current == nil || current.Metadata.UID != h.PodUID ||
				containerID(current) != h.ContainerID || current.Metadata.DeletionTimestamp != nil ||
				current.Metadata.Annotations[annoExec] != po.Metadata.Annotations[annoExec] {
				return errors.New("k8s: control gate identity changed")
			}
			return nil
		})
	ok := err == nil && code == 0
	if kill {
		outcome := "verified"
		if !ok {
			outcome = "unknown"
		}
		metrics.SandboxExecKillDuration.WithLabelValues(outcome).Observe(p.now().Sub(start).Seconds())
	}
	return ok
}

func (p *Provider) reclaim(ctx context.Context, po *pod) error {
	dctx, cancel := context.WithTimeout(ctx, controlWait)
	defer cancel()
	if err := p.deleteObserved(dctx, po); err != nil {
		return err
	}
	metrics.SandboxTerminationUnknown.WithLabelValues().Inc()
	return nil
}

func (p *Provider) updateObservedExec(ctx context.Context, po *pod, raw string) (*pod, error) {
	return p.retryPodWrite(ctx, po, func(current *pod) (*pod, error) {
		return p.setExec(ctx, current, raw)
	})
}

func (p *Provider) deleteObserved(ctx context.Context, po *pod) error {
	_, err := p.retryPodWrite(ctx, po, func(current *pod) (*pod, error) {
		return nil, p.deleteVersion(ctx, current)
	})
	return err
}

// 只刷新仍对应原 UID 和原句柄的版本。nil, nil 表示原 Pod 已不存在或删除已成功。
// 启动门控使用原始快照，且信号操作位于重试之外。
func (p *Provider) retryPodWrite(ctx context.Context, po *pod, write func(*pod) (*pod, error)) (*pod, error) {
	uid, raw := po.Metadata.UID, po.Metadata.Annotations[annoExec]
	var conflict error
	for range podWriteAttempts {
		updated, err := write(po)
		if isStatus(err, 404) {
			return nil, nil
		}
		if !isStatus(err, 409) {
			return updated, err
		}
		conflict = err
		current, err := p.get(ctx, po.Metadata.Name)
		if err != nil {
			return nil, err
		}
		if current == nil || current.Metadata.UID != uid {
			return nil, nil
		}
		if current.Metadata.Annotations[annoExec] != raw {
			return nil, errExecChanged
		}
		po = current
	}
	return nil, conflict
}

func (p *Provider) deleteVersion(ctx context.Context, po *pod) error {
	if po.Metadata.UID == "" || po.Metadata.ResourceVersion == "" {
		return errors.New("k8s: cannot delete pod without identity and version")
	}
	body := map[string]any{"gracePeriodSeconds": 0, "preconditions": map[string]string{
		"uid": po.Metadata.UID, "resourceVersion": po.Metadata.ResourceVersion,
	}}
	err := p.Client.do(ctx, "DELETE", p.Client.nsPath("pods/"+url.PathEscape(po.Metadata.Name)), "", body, nil)
	if isStatus(err, 404) {
		return nil
	}
	return err
}

// RunExecRecovery 每个 Provider 实例只需一个后台扫描器。接管不依赖沙箱队列有新的工作。
func (p *Provider) RunExecRecovery(ctx context.Context, logger *slog.Logger) {
	if !p.scanMu.TryLock() {
		return
	}
	defer p.scanMu.Unlock()
	if logger == nil {
		logger = slog.Default()
	}
	interval := p.ScanInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	timer := time.NewTicker(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := p.scanExecs(ctx); err != nil && ctx.Err() == nil {
				logger.Warn("sandbox exec recovery scan failed", "err_code", tracing.ErrorCode(err))
			}
		}
	}
}

func (p *Provider) scanExecs(ctx context.Context) error {
	q := url.Values{"labelSelector": {labelExec + "=true"}, "limit": {"128"}}
	var scanErr error
	for ctx.Err() == nil {
		var list struct {
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []pod `json:"items"`
		}
		lctx, cancel := context.WithTimeout(ctx, controlWait)
		err := p.Client.do(lctx, "GET", p.Client.nsPath("pods")+"?"+q.Encode(), "", nil, &list)
		cancel()
		if err != nil {
			return err
		}
		for i := range list.Items {
			po := &list.Items[i]
			if ctx.Err() != nil {
				return ctx.Err()
			}
			h, valid := decodeHandle(po.Metadata.Annotations[annoExec])
			if po.Metadata.DeletionTimestamp != nil || (valid && p.now().Before(h.Deadline)) {
				continue
			}
			rctx, cancel := context.WithTimeout(ctx, 3*controlWait)
			_, err := p.recoverExec(rctx, po)
			cancel()
			if err != nil && !isStatus(err, 409) && !errors.Is(err, errExecChanged) {
				scanErr = err
			}
		}
		if list.Metadata.Continue == "" {
			return scanErr
		}
		q.Set("continue", list.Metadata.Continue)
	}
	return ctx.Err()
}
