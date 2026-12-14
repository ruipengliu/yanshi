"""用隔离的本机网关验证托管循环和两个 v2 外部适配。入口 B 复用 Go 的 20 步矩阵。"""

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import ExitStack, contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
HOST = "127.0.0.1"
FRAMEWORKS = ("langgraph", "pydantic")


def ports():
    with ExitStack() as stack:
        result = {}
        for name in ("gateway", *FRAMEWORKS):
            sock = stack.enter_context(socket.socket())
            sock.bind((HOST, 0))
            result[name] = sock.getsockname()[1]
        return result


@contextmanager
def server(directory, port, *command):
    env = {k: os.environ[k] for k in ("HOME", "PATH", "TMPDIR", "LANG") if k in os.environ}
    env["NO_PROXY"] = HOST
    proc = subprocess.Popen(command, cwd=directory, env=env)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{command[0]} 启动失败，退出码 {proc.returncode}")
            try:
                with socket.create_connection((HOST, port), timeout=0.5):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise TimeoutError(f"{command[0]} 启动超时")
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def request(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=5) as response:
        return json.load(response)


def check(base, agent):
    sessions = base + "/v1/sessions"
    created = request(sessions, {"business_line": "demo", "end_user": "u", "agent": agent})
    session = sessions + "/" + created["session_id"]
    prior = None
    for i in range(2):
        body = {"input_id": f"msg-{i}"}
        if prior is None:
            body["text"] = "hello"
        else:
            body.update(redo=True, expected_run_id=prior)
        run = request(session + "/inputs", body)["run_id"]
        retry = request(session + "/inputs", body)
        if run == prior or not retry.get("duplicate") or retry["run_id"] != run:
            raise RuntimeError(f"{agent} 重试或重答返回了错误的 Run")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            state = request(session)
            status = next(r["status"] for r in state["runs"] if r["run_id"] == run)
            if status == "completed":
                break
            if status in ("failed", "interrupted"):
                raise RuntimeError(f"{agent} 运行失败，状态 {status}")
            time.sleep(0.1)
        else:
            raise TimeoutError(f"{agent} 未完成")
        visible = request(session + "/events?exclude_superseded=true")
        outputs = [json.loads(base64.b64decode(e["output_delivered"]["params_json"]))
                   for e in visible["events"] if "output_delivered" in e]
        hidden = [prior] if prior else []
        if outputs != [{"text": "echo: hello"}] or visible.get("superseded_runs", []) != hidden:
            raise RuntimeError(f"{agent} 第 {i + 1} 轮的交付或重答视图错误")
        prior = run
    print(f"通过 {agent} 的交付、重复提交与重答")


def main():
    port = ports()
    base = f"http://{HOST}:{port['gateway']}"
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        for name in ("agents", "loops", "keys"):
            (root / name).mkdir()
        subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", root / "keys/demo.pem"], check=True)
        shutil.copy(ROOT / "agents/echo.yaml", root / "agents")
        for fw in FRAMEWORKS:
            (root / f"agents/{fw}.yaml").write_text(
                f'name: {fw}\nversion: "1"\nloop:\n  server: {fw}\n  models: [echo/any]\ncontext: {{scope: run}}\n'
            )
            (root / f"loops/{fw}.yaml").write_text(
                f"name: {fw}\nbusiness_line: demo\nprotocol: v2\nurl: http://{HOST}:{port[fw]}\n"
            )
            stack.enter_context(server(
                ROOT / "sdk/python", port[fw], sys.executable, "-m", "yanshi_loop",
                "--framework", fw, "--port", str(port[fw]), "--model-base-url", base + "/v1/model",
            ))
        stack.enter_context(server(
            root, port["gateway"], ROOT / "bin/yanshi", "serve", "-addr", f"{HOST}:{port['gateway']}",
            "-kernel-step-keys", "keys", "-entry-a-rollout", "demo=100", "-entry-a-unified-text", "demo=100",
        ))
        for agent in ("echo", *FRAMEWORKS):
            check(base, agent)


if __name__ == "__main__":
    main()
