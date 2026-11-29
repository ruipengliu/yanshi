#!/usr/bin/env python3
"""yanshi 多 Agent 统一调度脚本（跨 macOS / Linux，无第三方依赖）。

用法：
  dispatch.py roles
  dispatch.py run <role> <workdir> <brief.md> <outdir> [--mode ro|check|rw] [--model M] [--effort E] [--network] [--allow RULES] [--timeout SEC] [--serial]
  dispatch.py resume <outdir> <followup.md> [--network] [--allow RULES] [--timeout SEC] [--serial]
  dispatch.py worktree add <card> [--base REF]
  dispatch.py worktree remove <card> [--delete-branch]

产物（位于 <outdir>）：
  report.md          最新一轮的最终回复（主控默认只读此文件）
  report-turn-N.md   各轮回复存档（便于多轮架构讨论与评审返工审计）
  meta.json          角色、引擎、模型、effort、权限档、工作目录与轮次元数据
  session            续聊会话 ID
  raw.log            原始输出日志（仅在失败、空回复或报告可疑时查看）
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
from typing import Any

# 内置角色预设（单一事实源，避免各处手写漂移）
ROLES: dict[str, dict[str, str]] = {
    "design-gemini": {
        "engine": "agy",
        "model": "gemini-4-neon-xhigh",
        "effort": "",
        "default_mode": "ro",
        "purpose": "架构方案 / 设计 / 决策讨论（Gemini 方）",
    },
    "design-codex": {
        "engine": "codex",
        "model": "gpt-6.2-astra",
        "effort": "xhigh",
        "default_mode": "ro",
        "purpose": "架构方案 / 设计 / 决策讨论（Codex 方）",
    },
    "coder": {
        "engine": "codex",
        "model": "gpt-6.2-sol",
        "effort": "xhigh",
        "default_mode": "rw",
        "purpose": "代码实现 / 重构 / 缺陷修复",
    },
    "reviewer": {
        "engine": "agy",
        "model": "gemini-4-neon-high",
        "effort": "",
        "default_mode": "ro",
        "purpose": "必要场景的独立代码评审",
    },
    "fast-gemini": {
        "engine": "agy",
        "model": "gemini-4-hydrogen-high",
        "effort": "",
        "default_mode": "ro",
        "purpose": "agy 宿主下的查询定位与构建/测试检查",
    },
    "fast-codex": {
        "engine": "codex",
        "model": "gpt-6.2-sol",
        "effort": "medium",
        "default_mode": "ro",
        "purpose": "codex 宿主下的查询定位与构建/测试检查",
    },
}

AGY_RO_RULES = [
    "read_file(*)",
    "command(pwd)",
    "command(ls)",
    "command(cat)",
    "command(head)",
    "command(tail)",
    "command(wc)",
    "command(grep)",
    "command(rg)",
    "command(find)",
    "command(echo)",
    "command(true)",
    "command(sort)",
    "command(uniq)",
    "command(cut)",
    "command(tr)",
    "command(diff)",
    "command(stat)",
    "command(tree)",
    "command(date)",
    "command(test)",
    "command(git status)",
    "command(git log)",
    "command(git diff)",
    "command(git show)",
    "command(git grep)",
    "command(git blame)",
    "command(git branch)",
    "command(git rev-parse)",
]

AGY_CHECK_EXTRA_RULES = [
    "command(make)",
    "command(go)",
    "command(buf)",
    "command(golangci-lint)",
    "command(dev)",
    "command(pnpm)",
    "command(npx)",
    "command(node)",
]

AGY_RW_EXTRA_RULES = [
    "command(git add)",
    "command(mkdir)",
    "command(mv)",
    "command(cp)",
    "command(chmod)",
]

AGY_RW_DENY_RULES = [
    "command(git push)",
    "command(git commit)",
    "command(git reset)",
    "command(git checkout)",
    "command(rm -rf)",
]

DEFAULT_TIMEOUT = 3600


def die(msg: str, code: int = 2) -> None:
    print(f"dispatch: {msg}", file=sys.stderr)
    sys.exit(code)


def parse_allow_rules(raw: str) -> list[str]:
    return [r.strip() for r in raw.split(",") if r.strip()]


@contextlib.contextmanager
def maybe_serial_lock(enabled: bool):
    if not enabled:
        yield
        return
    lock_dir = os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir()
    lock_path = pathlib.Path(lock_dir) / "yanshi-dispatch.lock"
    with open(lock_path, "w", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def git_root(cwd: pathlib.Path) -> pathlib.Path | None:
    res = subprocess.run(
        ["git", "-C", str(cwd), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return None
    return pathlib.Path(res.stdout.strip()).resolve()


def git_worktree_snapshot(workdir: pathlib.Path) -> dict[str, str] | None:
    """捕获 git 工作树状态摘要，用于 check 模式执行前后核对零源码改动。"""
    if git_root(workdir) is None:
        return None
    status = subprocess.run(
        ["git", "-C", str(workdir), "status", "--porcelain=v1", "--untracked-files=all"],
        capture_output=True,
        text=True,
        check=False,
    )
    diff = subprocess.run(
        ["git", "-C", str(workdir), "diff", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    if status.returncode != 0:
        return None
    return {
        "status": status.stdout,
        "diff_sha256": hashlib.sha256(diff.stdout.encode("utf-8", errors="replace")).hexdigest(),
    }


def agy_settings_json(mode: str, workdir: pathlib.Path, extra_allow: list[str]) -> str:
    allow = list(AGY_RO_RULES)
    if mode == "check":
        allow.extend(AGY_CHECK_EXTRA_RULES)
        allow.extend(extra_allow)
        deny = ["write_file(*)"]
    elif mode == "rw":
        allow.extend(AGY_CHECK_EXTRA_RULES)
        allow.extend(AGY_RW_EXTRA_RULES)
        allow.append(f"write_file({workdir})")
        allow.extend(extra_allow)
        deny = [f"write_file({workdir}/.git/)"] + list(AGY_RW_DENY_RULES)
    else:  # ro
        allow.extend(extra_allow)
        deny = ["write_file(*)"]
    return json.dumps({"permissions": {"allow": allow, "deny": deny}}, ensure_ascii=False)


def build_prompt_prefix(engine: str, mode: str, workdir: pathlib.Path, extra_allow: list[str]) -> str:
    leaf = "你是被派发的执行分包，直接独立完成本任务并按要求回报，不要再次调用 dispatch skill 或派生嵌套子代理。"
    if engine == "agy":
        if mode == "ro":
            base = (
                f"[运行约束] {leaf}只读模式（ro）：不得修改任何文件。"
                "shell 仅放行 pwd/ls/cat/head/tail/wc/grep/rg/find/echo/sort/uniq/cut/tr/diff/stat/tree "
                "及 git 只读子命令（status/log/diff/show/grep/blame/branch/rev-parse）；"
                "读文件与搜索优先用内置工具。"
            )
        elif mode == "check":
            base = (
                f"[运行约束] {leaf}检查模式（check）：只运行构建、测试或检查命令并汇报摘要，"
                "禁止修改、创建或删除仓库内任何文件。"
                "shell 额外放行 make/go/buf/golangci-lint/dev/pnpm/npx/node；"
                "若存在 .local/macmini/README.md 须先读并遵循。"
            )
        else:
            base = (
                f"[运行约束] {leaf}读写模式（rw）：文件只能写在 {workdir} 内，"
                "禁止执行 git commit/push/reset/checkout 或 rm -rf。"
            )
        if extra_allow:
            base += f" 另放行：{', '.join(extra_allow)}。"
        base += " 组合命令（|、&&、||）的每一段都必须在放行表内，否则整轮会被拒绝；需要额外命令请在报告末尾说明。"
        return base

    # codex
    if mode == "ro":
        return f"[运行约束] {leaf}只读模式（ro）：不得修改任何文件，仅分析并按简报要求交付结论。"
    if mode == "check":
        return (
            f"[运行约束] {leaf}检查模式（check）：只运行构建、测试或检查命令并汇报摘要，"
            "禁止修改、创建或删除仓库内任何文件（测试日志请写到 /tmp）；"
            "若存在 .local/macmini/README.md 须先读并遵循。"
        )
    return (
        f"[运行约束] {leaf}读写模式（rw）：仅在 {workdir} 内按简报范围修改代码与测试，"
        "禁止执行 git commit、git push 或破坏性重置；超出范围的改动写入报告并停下。"
    )


def parse_agy_json(output: str) -> dict[str, Any] | None:
    """从单轮 agy --output-format json 输出中提取结果对象。"""
    stripped = output.strip()
    if stripped.startswith("{"):
        try:
            obj = json.loads(stripped)
            if isinstance(obj, dict) and "conversation_id" in obj:
                return obj
        except json.JSONDecodeError:
            pass
    for line in reversed(output.splitlines()):
        s = line.strip()
        if s.startswith("{") and '"conversation_id"' in s:
            try:
                obj = json.loads(s)
                if isinstance(obj, dict):
                    return obj
            except json.JSONDecodeError:
                continue
    return None


def run_agy(
    *,
    model: str,
    mode: str,
    workdir: pathlib.Path,
    prompt_text: str,
    outdir: pathlib.Path,
    turn: int,
    extra_allow: list[str],
    timeout: int,
    session: str | None,
) -> tuple[int, str, str | None, str]:
    cmd = ["agy", "--model", model]
    if mode == "rw":
        cmd.extend(["--mode", "accept-edits"])
    if session:
        cmd.extend(["--conversation", session])
    cmd.extend([
        "--settings",
        agy_settings_json(mode, workdir, extra_allow),
        "--output-format",
        "json",
        f"-p={prompt_text}",
    ])

    env = os.environ.copy()
    env.setdefault("CI", "true")

    timed_out = False
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(workdir),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        rc = proc.returncode
        combined = proc.stdout + (("\n[stderr]\n" + proc.stderr) if proc.stderr else "")
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        rc = 124
        out_s = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        err_s = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        combined = out_s + (("\n[stderr]\n" + err_s) if err_s else "") + f"\n[timeout after {timeout}s]\n"

    append_raw_log(outdir / "raw.log", turn, cmd, combined)

    if timed_out:
        return 124, f"（agy 执行超时：{timeout}s，见 raw.log）\n", session, f"status=timeout timeout={timeout}s"

    obj = parse_agy_json(combined)
    if obj is None:
        return rc or 1, "（agy 未返回 JSON 结果，见 raw.log）\n", session, f"status=error exit={rc}"

    rep = obj.get("response") or "（空回复）"
    denied = obj.get("denied_actions") or []
    if denied:
        names = ", ".join(str(d.get("display_name") or d.get("action") or "?") for d in denied)
        rep += f"\n\n---\n被拒绝的动作（需 --allow 放行或调整方式）：{names}\n"
    new_session = obj.get("conversation_id") or session
    usage = obj.get("usage") or {}
    summary = f"status={obj.get('status')} tokens={usage.get('total_tokens')} denied={len(denied)}"
    return (0 if obj.get("status") != "error" and rc == 0 else (rc or 1)), rep, new_session, summary


def run_codex(
    *,
    model: str,
    effort: str,
    mode: str,
    network: bool,
    workdir: pathlib.Path,
    prompt_text: str,
    outdir: pathlib.Path,
    turn: int,
    timeout: int,
    session: str | None,
) -> tuple[int, str, str | None, str]:
    if mode == "ro":
        sandbox = "read-only"
    elif network:
        sandbox = "danger-full-access"
    else:
        sandbox = "workspace-write"

    report_tmp = outdir / f".report-turn-{turn}.tmp"
    if report_tmp.exists():
        report_tmp.unlink()

    if session:
        cmd = [
            "codex",
            "exec",
            "resume",
            session,
            "-m",
            model,
            "-c",
            f'sandbox_mode="{sandbox}"',
            "-c",
            'approval_policy="never"',
            "--skip-git-repo-check",
            "-o",
            str(report_tmp),
        ]
    else:
        cmd = [
            "codex",
            "exec",
            "-m",
            model,
            "-s",
            sandbox,
            "-c",
            'approval_policy="never"',
            "--skip-git-repo-check",
            "-o",
            str(report_tmp),
        ]
    if effort:
        cmd.extend(["-c", f'model_reasoning_effort="{effort}"'])
    cmd.append("-")

    env = os.environ.copy()
    env.setdefault("CI", "true")
    if sandbox == "workspace-write" and not env.get("GOCACHE"):
        gocache = pathlib.Path(tempfile.gettempdir()) / "yanshi-dispatch-gocache"
        gocache.mkdir(parents=True, exist_ok=True)
        env["GOCACHE"] = str(gocache)

    timed_out = False
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(workdir),
            env=env,
            input=prompt_text,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        rc = proc.returncode
        combined = proc.stdout + (("\n[stderr]\n" + proc.stderr) if proc.stderr else "")
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        rc = 124
        out_s = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        err_s = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        combined = out_s + (("\n[stderr]\n" + err_s) if err_s else "") + f"\n[timeout after {timeout}s]\n"

    append_raw_log(outdir / "raw.log", turn, cmd, combined)

    new_session = session
    if not new_session:
        m = re.search(r"session id:\s*([0-9a-fA-F-]+)", combined)
        if m:
            new_session = m.group(1)

    tokens = "?"
    tm = re.search(r"tokens used\s*\n\s*([0-9,]+)", combined)
    if tm:
        tokens = tm.group(1).replace(",", "")

    if timed_out:
        return 124, f"（codex 执行超时：{timeout}s，见 raw.log）\n", new_session, f"status=timeout timeout={timeout}s"

    if report_tmp.exists():
        rep = report_tmp.read_text(encoding="utf-8", errors="replace")
        report_tmp.unlink()
    else:
        rep = f"（codex 未写入输出文件，exit={rc}，见 raw.log）\n"

    summary = f"exit={rc} sandbox={sandbox} tokens={tokens}"
    return rc, rep, new_session, summary


def append_raw_log(path: pathlib.Path, turn: int, cmd: list[str], text: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    # 屏蔽 agy -p=... 的整段提示词以免日志头过长，其余参数保留
    redacted = [c[:60] + "..." if c.startswith("-p=") and len(c) > 60 else c for c in cmd]
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(f"\n=== TURN {turn} ({ts}) cmd={redacted} ===\n")
        fh.write(text)
        if not text.endswith("\n"):
            fh.write("\n")


def execute_turn(
    *,
    meta: dict[str, Any],
    prompt_file: pathlib.Path,
    outdir: pathlib.Path,
    timeout: int,
    serial: bool,
    session: str | None,
) -> int:
    workdir = pathlib.Path(meta["workdir"])
    engine = meta["engine"]
    model = meta["model"]
    effort = meta.get("effort") or ""
    mode = meta["mode"]
    network = bool(meta.get("network", False))
    extra_allow = list(meta.get("allow") or [])
    turn = int(meta.get("turns", 0)) + 1

    body = prompt_file.read_text(encoding="utf-8")
    prefix = build_prompt_prefix(engine, mode, workdir, extra_allow)
    full_prompt = f"{prefix}\n\n{body}"

    before_snap = git_worktree_snapshot(workdir) if mode == "check" else None

    t0 = time.monotonic()
    with maybe_serial_lock(serial):
        if engine == "agy":
            rc, rep, new_session, summary = run_agy(
                model=model,
                mode=mode,
                workdir=workdir,
                prompt_text=full_prompt,
                outdir=outdir,
                turn=turn,
                extra_allow=extra_allow,
                timeout=timeout,
                session=session,
            )
        elif engine == "codex":
            rc, rep, new_session, summary = run_codex(
                model=model,
                effort=effort,
                mode=mode,
                network=network,
                workdir=workdir,
                prompt_text=full_prompt,
                outdir=outdir,
                turn=turn,
                timeout=timeout,
                session=session,
            )
        else:
            die(f"未知引擎: {engine}")
    elapsed = time.monotonic() - t0

    # check 模式零改动守卫
    if mode == "check" and before_snap is not None:
        after_snap = git_worktree_snapshot(workdir)
        if after_snap is not None and after_snap != before_snap:
            rep += (
                "\n\n---\n[GUARDRAIL VIOLATION] check 模式检测到工作树被修改！\n"
                f"执行前 status:\n{before_snap['status'] or '(clean)'}\n"
                f"执行后 status:\n{after_snap['status'] or '(clean)'}\n"
            )
            rc = 3

    if rep and not rep.endswith("\n"):
        rep += "\n"
    (outdir / f"report-turn-{turn}.md").write_text(rep, encoding="utf-8")
    (outdir / "report.md").write_text(rep, encoding="utf-8")
    if new_session:
        (outdir / "session").write_text(new_session + "\n", encoding="utf-8")

    meta["turns"] = turn
    meta["last_summary"] = summary
    (outdir / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(
        f"role={meta['role']} engine={engine} model={model}"
        + (f" effort={effort}" if effort else "")
        + f" mode={mode} turn={turn} elapsed={elapsed:.1f}s {summary}"
    )
    print(f"report: {outdir / 'report.md'}")
    return rc


def cmd_roles(_args: argparse.Namespace) -> int:
    print(f"{'ROLE':<15} {'ENGINE':<7} {'MODEL':<24} {'EFFORT':<8} {'MODE':<6} PURPOSE")
    for name, cfg in ROLES.items():
        print(
            f"{name:<15} {cfg['engine']:<7} {cfg['model']:<24} "
            f"{(cfg['effort'] or '-'):<8} {cfg['default_mode']:<6} {cfg['purpose']}"
        )
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    if args.role not in ROLES:
        die(f"未知角色 {args.role!r}，可选：{', '.join(ROLES)}")
    cfg = ROLES[args.role]
    workdir = pathlib.Path(args.workdir).resolve()
    prompt_file = pathlib.Path(args.brief).resolve()
    outdir = pathlib.Path(args.outdir).resolve()
    if not workdir.is_dir():
        die(f"workdir 不存在或不是目录: {workdir}")
    if not prompt_file.is_file():
        die(f"brief 文件不存在: {prompt_file}")
    outdir.mkdir(parents=True, exist_ok=True)

    mode = args.mode or cfg["default_mode"]
    if mode not in ("ro", "check", "rw"):
        die(f"mode 只能是 ro / check / rw，收到: {mode}")

    allow_rules = parse_allow_rules(os.environ.get("DISPATCH_ALLOW", ""))
    if args.allow:
        allow_rules.extend(parse_allow_rules(args.allow))

    timeout = args.timeout or int(os.environ.get("DISPATCH_TIMEOUT", DEFAULT_TIMEOUT))
    serial = args.serial or os.environ.get("DISPATCH_SERIAL", "") in ("1", "true", "yes")

    meta: dict[str, Any] = {
        "role": args.role,
        "engine": cfg["engine"],
        "model": args.model or cfg["model"],
        "effort": args.effort if args.effort is not None else cfg["effort"],
        "mode": mode,
        "network": bool(args.network),
        "allow": allow_rules,
        "workdir": str(workdir),
        "turns": 0,
    }
    return execute_turn(
        meta=meta,
        prompt_file=prompt_file,
        outdir=outdir,
        timeout=timeout,
        serial=serial,
        session=None,
    )


def cmd_resume(args: argparse.Namespace) -> int:
    outdir = pathlib.Path(args.outdir).resolve()
    prompt_file = pathlib.Path(args.followup).resolve()
    meta_path = outdir / "meta.json"
    session_path = outdir / "session"
    if not meta_path.is_file():
        die(f"{outdir} 缺少 meta.json，无法续聊")
    if not session_path.is_file():
        die(f"{outdir} 缺少 session，无法续聊")
    if not prompt_file.is_file():
        die(f"followup 文件不存在: {prompt_file}")

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    session = session_path.read_text(encoding="utf-8").strip()
    if not session:
        die(f"{session_path} 为空，无法续聊")

    if args.network:
        meta["network"] = True
    if args.allow:
        existing = list(meta.get("allow") or [])
        for r in parse_allow_rules(args.allow):
            if r not in existing:
                existing.append(r)
        meta["allow"] = existing

    timeout = args.timeout or int(os.environ.get("DISPATCH_TIMEOUT", DEFAULT_TIMEOUT))
    serial = args.serial or os.environ.get("DISPATCH_SERIAL", "") in ("1", "true", "yes")

    return execute_turn(
        meta=meta,
        prompt_file=prompt_file,
        outdir=outdir,
        timeout=timeout,
        serial=serial,
        session=session,
    )


def cmd_worktree(args: argparse.Namespace) -> int:
    root = git_root(pathlib.Path.cwd())
    if root is None:
        die("当前目录不在 git 仓库内")
    card = args.card
    if not re.fullmatch(r"[A-Za-z0-9._-]+", card):
        die(f"非法 card 名称 {card!r}，仅允许字母、数字、点、下划线与连字符")
    wt_dir = root / ".agents" / "worktrees" / card
    branch = f"dispatch/{card}"

    if args.wt_action == "add":
        dirty = subprocess.run(
            ["git", "-C", str(root), "status", "--porcelain=v1"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout.strip()
        if dirty:
            print(
                "dispatch: 注意——主工作树存在未提交改动；新建 worktree 基于 "
                f"{args.base}，不会包含主工作树未提交内容。",
                file=sys.stderr,
            )
        wt_dir.parent.mkdir(parents=True, exist_ok=True)
        res = subprocess.run(
            ["git", "-C", str(root), "worktree", "add", str(wt_dir), "-b", branch, args.base],
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            die(f"创建 worktree 失败：\n{res.stderr.strip()}")
        print(wt_dir)
        return 0

    if args.wt_action == "remove":
        cmd = ["git", "-C", str(root), "worktree", "remove"]
        if args.force:
            cmd.append("--force")
        cmd.append(str(wt_dir))
        res = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if res.returncode != 0:
            die(f"移除 worktree 失败：\n{res.stderr.strip()}")
        if args.delete_branch:
            del_flag = "-D" if args.force else "-d"
            br = subprocess.run(
                ["git", "-C", str(root), "branch", del_flag, branch],
                capture_output=True,
                text=True,
                check=False,
            )
            if br.returncode != 0:
                print(f"dispatch: 分支 {branch} 未删除：{br.stderr.strip()}", file=sys.stderr)
        print(f"removed: {wt_dir}")
        return 0

    die(f"未知 worktree 操作: {args.wt_action}")
    return 2


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="dispatch.py", description="yanshi 多 Agent 统一调度脚本")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("roles", help="列出所有内置角色预设")

    p_run = sub.add_parser("run", help="派发一张新任务卡")
    p_run.add_argument("role", choices=sorted(ROLES.keys()), help="角色预设名")
    p_run.add_argument("workdir", help="执行目录（仓库根目录或 worktree 路径）")
    p_run.add_argument("brief", help="简报 Markdown 文件路径")
    p_run.add_argument("outdir", help="输出目录（建议 /tmp/yanshi-dispatch/<run>/<card>）")
    p_run.add_argument("--mode", choices=("ro", "check", "rw"), help="覆盖角色默认权限档")
    p_run.add_argument("--model", help="覆盖模型 ID")
    p_run.add_argument("--effort", help="覆盖 codex reasoning effort")
    p_run.add_argument("--network", action="store_true", help="codex 在 check/rw 下启用完整执行/网络（用于 dev/eval）")
    p_run.add_argument("--allow", help="agy 额外放行规则（逗号分隔）")
    p_run.add_argument("--timeout", type=int, help="超时秒数（默认 3600）")
    p_run.add_argument("--serial", action="store_true", help="启用跨平台全局串行锁（低内存机器用）")

    p_res = sub.add_parser("resume", help="在同一会话中续聊返工或进入下一轮讨论")
    p_res.add_argument("outdir", help="首次 run 使用的输出目录")
    p_res.add_argument("followup", help="续聊简报文件路径")
    p_res.add_argument("--network", action="store_true", help="本轮起启用网络权限（codex）")
    p_res.add_argument("--allow", help="追加 agy 额外放行规则（逗号分隔）")
    p_res.add_argument("--timeout", type=int, help="超时秒数（默认 3600）")
    p_res.add_argument("--serial", action="store_true", help="启用跨平台全局串行锁")

    p_wt = sub.add_parser("worktree", help="管理 .agents/worktrees/<card> 隔离工作树")
    wt_sub = p_wt.add_subparsers(dest="wt_action", required=True)
    p_wt_add = wt_sub.add_parser("add", help="新建隔离工作树与 dispatch/<card> 分支")
    p_wt_add.add_argument("card", help="任务卡名（用于目录名与分支名）")
    p_wt_add.add_argument("--base", default="HEAD", help="基线 ref（默认 HEAD）")
    p_wt_rm = wt_sub.add_parser("remove", help="移除隔离工作树")
    p_wt_rm.add_argument("card", help="任务卡名")
    p_wt_rm.add_argument("--delete-branch", action="store_true", help="同步删除 dispatch/<card> 分支")
    p_wt_rm.add_argument("--force", action="store_true", help="强制移除脏 worktree / 未合入分支")

    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.cmd == "roles":
        return cmd_roles(args)
    if args.cmd == "run":
        return cmd_run(args)
    if args.cmd == "resume":
        return cmd_resume(args)
    if args.cmd == "worktree":
        return cmd_worktree(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
