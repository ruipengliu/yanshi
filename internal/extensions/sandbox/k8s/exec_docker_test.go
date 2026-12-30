package k8s

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
)

const dockerTestImage = "python:3.12-slim"

func TestExecProcessGroupsDocker(t *testing.T) {
	if os.Getenv("YANSHI_TEST_DOCKER") == "" {
		t.Skip("YANSHI_TEST_DOCKER not set")
	}
	t.Run("orphan-reaped", func(t *testing.T) { testExecCancellationDocker(t, false) })
	t.Run("live-escape", func(t *testing.T) { testExecCancellationDocker(t, true) })
	t.Run("zombie-only", testZombieGroupDocker)
	t.Run("timeout-and-gate", testExecGateDocker)
	t.Run("live-thread-zombie-leader", testLiveThreadDocker)
	t.Run("normal-exit-live-thread", testSuccessfulExitReclaimedDocker)
}

func testLiveThreadDocker(t *testing.T) {
	id := runSandboxDocker(t)
	ready := make(chan string, 1)
	f, p := newExecAPI(t, dockerExecHandler(t, id, ready))
	before := unknownCount(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := p.Exec(ctx, "sandbox-id", sandbox.ExecRequest{Argv: []string{"python3", "-c", liveThreadWorkload, "hold"}})
		done <- err
	}()
	select {
	case line := <-ready:
		if line != "Z 2" {
			t.Fatalf("expected zombie leader and live writer, got %q", line)
		}
	case err := <-done:
		t.Fatalf("exec ended before the thread was ready: %v", err)
	case <-time.After(12 * time.Second):
		t.Fatal("live thread did not reach readiness")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("exec cancel = %v", err)
	}
	f.mu.Lock()
	uid, deletes := f.po.Metadata.UID, len(f.deletes)
	f.mu.Unlock()
	if uid != "" || deletes != 1 || unknownCount(t) != before+1 {
		t.Fatalf("zombie leader with a live thread must cause unknown and reclamation: deletes=%d unknown delta=%v", deletes, unknownCount(t)-before)
	}

	// 用同一仍含活线程的测试容器模拟缺失注解的旧 Pod，校验预检在启动器出现之前就拒绝。
	dockerHandler := dockerExecHandler(t, id, nil)
	_, next := newExecAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if argv := r.URL.Query()["command"]; len(argv) > 2 && argv[2] == startExec {
			t.Error("started a launcher alongside a live residual thread")
			http.Error(w, "unexpected launcher", 500)
			return
		}
		dockerHandler(w, r)
	})
	if _, err := next.Exec(t.Context(), "sandbox-id", sandbox.ExecRequest{Argv: []string{"true"}}); err == nil ||
		!strings.Contains(err.Error(), "cannot verify idle pod") {
		t.Fatalf("expected preflight to reject the residual thread, got %v", err)
	}
}

func testSuccessfulExitReclaimedDocker(t *testing.T) {
	id := runSandboxDocker(t)
	f, p := newExecAPI(t, dockerExecHandler(t, id, nil))
	before := unknownCount(t)
	res, err := p.Exec(t.Context(), "sandbox-id", sandbox.ExecRequest{Argv: []string{"python3", "-c", liveThreadWorkload}})
	if err != nil || res.ExitCode != 0 || string(res.Stdout) != "Z 2\n" ||
		!strings.Contains(sandbox.FormatExec(res), "未保存的 /workspace 改动丢失") {
		t.Fatalf("normal exit and reclamation = %+v, %v", res, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.po.Metadata.UID != "" || len(f.deletes) != 1 || unknownCount(t) != before+1 {
		t.Fatal("expected Pod reclamation after normal exit left a live thread")
	}
}

// SYS_exit 只退主线程。副线程在看到组长变成 Z 后写入工作区，再报告真实的内核状态。
const liveThreadWorkload = `
import ctypes, os, sys, threading, time
r, w = os.pipe()
if os.fork() == 0:
    os.setsid()
    os.close(r)
    for fd in (0, 1, 2):
        os.close(fd)
    pid = os.getpid()
    syscall_exit = {"aarch64": 93, "x86_64": 60}[os.uname().machine]
    libc = ctypes.CDLL(None)
    def writer():
        while True:
            with open(f"/proc/{pid}/stat") as f:
                fields = f.read().rsplit(") ", 1)[1].split()
            if fields[0] == "Z":
                break
            time.sleep(.01)
        with open("/workspace/live-thread", "w") as f:
            f.write("running")
        os.write(w, f"{fields[0]} {fields[17]}\n".encode())
        os.close(w)
        while True:
            time.sleep(1)
            with open("/workspace/live-thread", "a") as f:
                f.write("running")
    threading.Thread(target=writer).start()
    libc.syscall(syscall_exit, 0)
    os.abort()
os.close(w)
print(os.read(r, 64).decode().strip(), flush=True)
if sys.argv[1:] == ["hold"]:
    time.sleep(60)
`

func runSandboxDocker(t *testing.T) string {
	t.Helper()
	p := Provider{Image: dockerTestImage}
	p.defaults()
	spec := p.podSpec("sandbox-id")["spec"].(map[string]any)
	entry := spec["containers"].([]any)[0].(map[string]any)["command"].([]string)
	args := []string{"run", "-d", "--rm", "--network=none", "--user=1000:1000", "--workdir=/workspace",
		"--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only",
		"--tmpfs=/workspace:rw,uid=1000,gid=1000", "--entrypoint", entry[0], dockerTestImage}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", append(args, entry[1:]...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("start Docker sandbox: %v\n%s", err, out)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
			t.Errorf("remove Docker sandbox: %v\n%s", err, out)
		}
	})
	return id
}

func testExecCancellationDocker(t *testing.T, escape bool) {
	t.Helper()
	id := runSandboxDocker(t)
	ready := make(chan string, 1)
	f, p := newExecAPI(t, dockerExecHandler(t, id, ready))
	before := unknownCount(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		ctx := sandbox.WithSandbox(ctx, "sandbox-id", "docker-call")
		_, err := p.Exec(ctx, "sandbox-id", sandbox.ExecRequest{
			Argv: []string{"python3", "-c", orphanWorkload, strconv.FormatBool(escape)},
		})
		done <- err
	}()
	var childPID, orphanPID string
	select {
	case line := <-ready:
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("bad readiness from user workload: %q", line)
		}
		childPID, orphanPID = fields[0], fields[1]
	case err := <-done:
		t.Fatalf("exec ended before spawning an orphan: %v", err)
	case <-time.After(12 * time.Second):
		t.Fatal("user workload did not reach readiness")
	}
	if !escape {
		po, err := p.get(t.Context(), podName("sandbox-id"))
		if err != nil {
			t.Fatal(err)
		}
		h, valid := decodeHandle(po.Metadata.Annotations[annoExec])
		if !valid {
			t.Fatal("exec did not persist an identity")
		}
		h.StartTime++
		if p.control(t.Context(), po, h, true) {
			t.Fatal("control accepted a different group leader identity")
		}
		if state := dockerOrphanState(t, id, childPID, orphanPID); state != "live live" {
			t.Fatalf("a different start tick must leave the group alive: %q", state)
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("exec cancel = %v", err)
		}
	case <-time.After(16 * time.Second):
		t.Fatal("exec cancel did not finish")
	}

	// 将 Docker 命名空间里的实测状态与 Provider 的回收判定关联。
	state := dockerOrphanState(t, id, childPID, orphanPID)
	t.Logf("child/orphan after cancellation: %s", state)

	f.mu.Lock()
	defer f.mu.Unlock()
	delta := unknownCount(t) - before
	if escape {
		if f.po.Metadata.UID != "" || len(f.deletes) != 1 || delta != 1 {
			t.Fatalf("live orphan must cause unknown and Pod reclamation: deletes=%v unknown delta=%v", f.deletes, delta)
		}
		if state != "gone live" {
			t.Fatalf("expected group child reaped and escaped orphan still live: %q", state)
		}
		return
	}
	if f.po.Metadata.UID != "pod-1" || f.label || f.po.Metadata.Annotations[annoExec] != "" || len(f.deletes) != 0 || delta != 0 {
		t.Fatalf("ordinary cancellation must preserve pod and clear handle: deletes=%v unknown delta=%v", f.deletes, delta)
	}
	if state != "gone gone" {
		t.Fatalf("PID 1 did not reap killed children: %q", state)
	}
}

func dockerOrphanState(t *testing.T, id, child, orphan string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", id, "python3", "-c", inspectOrphan, child, orphan).CombinedOutput()
	if err != nil {
		t.Fatalf("inspect orphan: %v\n%s", err, out)
	}
	state, shell, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	t.Logf("image /bin/sh resolves to %s", shell)
	return state
}

// 确认孙进程已由 PID 1 收养再报就绪。反例额外创建会话逃离原进程组。
const orphanWorkload = `
import os, subprocess, sys, time
child = subprocess.Popen(["sleep", "60"])
r, w = os.pipe()
parent = os.fork()
if parent == 0:
    if os.fork() != 0:
        os._exit(0)
    if sys.argv[1] == "true":
        os.setsid()
    while os.getppid() != 1:
        time.sleep(.01)
    for fd in (0, 1, 2):
        os.close(fd)
    os.write(w, str(os.getpid()).encode())
    os.close(w)
    time.sleep(60)
    os._exit(0)
os.close(w)
orphan = os.read(r, 64).decode()
os.waitpid(parent, 0)
assert os.getpgid(child.pid) == os.getpgrp()
assert (os.getpgid(int(orphan)) != os.getpgrp()) == (sys.argv[1] == "true")
open("/workspace/unsaved", "w").write("keep")
print(child.pid, orphan, flush=True)
child.wait()
`

const inspectOrphan = `
import os, sys
def state(pid):
    try:
        with open("/proc/" + pid + "/stat") as f:
            return "zombie" if f.read().rsplit(") ", 1)[1].split()[0] == "Z" else "live"
    except FileNotFoundError:
        return "gone"
assert open("/workspace/unsaved").read() == "keep"
print(*(state(pid) for pid in sys.argv[1:]))
print(os.path.realpath("/bin/sh"))
`

func testZombieGroupDocker(t *testing.T) {
	id := runSandboxDocker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	// 保留一个尚未 wait 的组长。探针前后均核对状态，确保确实验证了仍在 /proc 中的僵尸。
	probe := idleCheck + `
proc_stat "/proc/$1/stat" && [ "$state" = Z ] && [ "$pgrp" = "$1" ] &&
kill -0 "-$1" && idle && idle "$1" &&
proc_stat "/proc/$1/stat" && [ "$state" = Z ]
`
	out, err := exec.CommandContext(ctx, "docker", "exec", id, "python3", "-c", zombieGroup, probe).CombinedOutput()
	if err != nil {
		t.Fatalf("zombie group counted as live: %v\n%s", err, out)
	}
}

const zombieGroup = `
import os, sys, time
pid = os.fork()
if pid == 0:
    os.setsid()
    os._exit(0)
while True:
    with open(f"/proc/{pid}/stat") as f:
        if f.read().rsplit(") ", 1)[1].split()[0] == "Z":
            break
    time.sleep(.01)
os.execl("/bin/sh", "sh", "-c", sys.argv[1], "probe", str(pid))
`

func testExecGateDocker(t *testing.T) {
	id := runSandboxDocker(t)
	_, p := newExecAPI(t, dockerExecHandler(t, id, nil))
	p.Clock = nil
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	res, err := p.Exec(ctx, "sandbox-id", sandbox.ExecRequest{Argv: []string{"sleep", "60"}, Timeout: time.Second})
	if err != nil || res.ExitCode != 137 || !res.TimedOut {
		t.Fatalf("timeout = %+v, %v", res, err)
	}
	res, err = p.Exec(ctx, "sandbox-id", sandbox.ExecRequest{Argv: []string{"cat"}, Stdin: []byte("abc\n")})
	if err != nil || res.ExitCode != 0 || string(res.Stdout) != "abc\n" || len(res.Stderr) != 0 {
		t.Fatalf("stdin = %+v, %v", res, err)
	}
	blocked := launchArgs("blocked", time.Minute, []string{"sh", "-c", "echo user-ran"})
	blocked[8] = durationSeconds(250 * time.Millisecond)
	cmd := exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", id}, blocked...)...)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close() // 保持 stdin 打开，确保由门控计时器退出。
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 || stdout.Len() != 0 ||
		!strings.HasPrefix(stderr.String(), "blocked ") {
		t.Fatalf("blocked gate = %q, %q, %v", stdout.String(), stderr.String(), err)
	}
}

// apiserver 的 Pod 元数据留在测试进程里，exec 的字节流交给真实的 Linux 进程。
func dockerExecHandler(t *testing.T, containerID string, ready chan<- string) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		argv := q["command"]
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", containerID}, argv...)...)
		in, err := cmd.StdinPipe()
		if err != nil {
			t.Error(err)
			return
		}
		out := &dockerExecOutput{ctx: ctx, conn: conn, channel: chStdout}
		if len(argv) > 2 && argv[2] == startExec {
			out.ready = ready
		}
		cmd.Stdout = out
		cmd.Stderr = &dockerExecOutput{ctx: ctx, conn: conn, channel: chStderr}
		if err := cmd.Start(); err != nil {
			t.Error(err)
			return
		}
		if q.Get("stdin") == "true" {
			go func() {
				defer in.Close()
				for {
					_, frame, err := conn.Read(ctx)
					if err != nil || len(frame) == 0 || frame[0] != chStdin {
						return
					}
					if _, err := in.Write(frame[1:]); err != nil {
						return
					}
				}
			}()
		} else {
			_ = in.Close()
		}

		result := `{"status":"Success"}`
		if err := cmd.Wait(); err != nil {
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				return
			}
			result = fmt.Sprintf(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"%d"}]}}`, exit.ExitCode())
		}
		_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chError}, result...))
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}
}

type dockerExecOutput struct {
	ctx     context.Context
	conn    *websocket.Conn
	channel byte
	ready   chan<- string
	line    []byte
}

func (o *dockerExecOutput) Write(data []byte) (int, error) {
	if o.ready != nil {
		o.line = append(o.line, data...)
		if n := bytes.IndexByte(o.line, '\n'); n >= 0 {
			o.ready <- string(o.line[:n])
			o.ready = nil
		}
	}
	// 断流只关闭传输，Linux 负载继续由独立控制连接清理。
	_ = o.conn.Write(o.ctx, websocket.MessageBinary, append([]byte{o.channel}, data...))
	return len(data), nil
}
