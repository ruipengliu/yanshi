#!/usr/bin/env bash
# A/B 评测（docs/design/m4-eval.md §4，make eval-ab）：在临时 git worktree 中检出对照提交，跑同样的评测，
# 再在当前工作区跑一遍，把当前相对基线的每个回归用例分成"两边都回归（模型或波动）"与"只在当前回归（代码）"。
#
#   scripts/eval-ab.sh <BASE> <目标> [EVAL_FLAGS...]
#
# BASE 为空时取基线记录的提交（yanshi eval-ab -print-base）；目标是 eval、eval-kernel 或 eval-xinli，
# 对照提交的 Makefile 没有该目标时改用 make eval（旧提交只有一个评测目标）。两边各用自己的 Makefile、
# AgentDef 与用例，EVAL_FLAGS 相同。消耗约两倍于该目标的 token 与时间：两边依次运行，并发与 make eval 相同。
# 结果在 eval-results/ab-<时间>/：base/、current/ 是两边的报告，ab.md 是归类。
#
# 环境变量 BASE_SRC 指向已检出对照提交的源码目录时直接使用它，不建 worktree（须同时给出 BASE）。
# 经 dev 在 Mac mini 运行时同步的源码不含 .git，只能这样做：本机为 BASE 建 worktree 并在其中 dev sync，
# 再在当前工作树 dev run 'make eval-ab BASE=<提交> BASE_SRC=<对照源码的远端目录>'（目录见 dev status）。
set -euo pipefail

base=${1:-}
target=${2:-eval}
shift $(($# < 2 ? $# : 2))
given=$base
flags=
if [ $# -gt 0 ]; then
  flags=$(printf '%q ' "$@")
fi

base_src=${BASE_SRC:-}
if [ -n "$base_src" ]; then
  [ -n "$base" ] || { echo "eval-ab: 给出 BASE_SRC 时须同时给出 BASE" >&2; exit 2; }
  [ -f "$base_src/Makefile" ] || { echo "eval-ab: BASE_SRC=$base_src 中没有 Makefile" >&2; exit 2; }
  root=$(pwd)
elif ! root=$(git rev-parse --show-toplevel 2>/dev/null); then
  echo "eval-ab: 当前目录不在 git 工作区中（经 dev 同步的源码不含 .git），用 BASE_SRC 指定对照提交的源码目录" >&2
  exit 2
fi
cd "$root"
if [ -z "$base" ]; then
  base=$(./bin/yanshi eval-ab -print-base evals/baselines/default.json apps/xinli/evals/baselines/default.json)
fi
if [ -z "$base_src" ]; then
  base=$(git rev-parse --verify --quiet "$base^{commit}") || { echo "eval-ab: 找不到提交 ${given:-$base}" >&2; exit 2; }
fi

out="$root/eval-results/ab-$(date +%Y%m%d-%H%M%S)"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/yanshi-eval-ab.XXXXXX")
wt="$tmp/base"
cleanup() {
  if [ -z "$base_src" ]; then
    git -C "$root" worktree remove --force "$wt" >/dev/null 2>&1 || true
    git -C "$root" worktree prune
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
mkdir -p "$out"
if [ -n "$base_src" ]; then
  wt=$base_src
else
  git worktree add --detach --quiet "$wt" "$base"
fi
echo "eval-ab: 对照提交 ${base:0:12}，源码 $wt，结果 $out" >&2

base_target=$target
if ! grep -qE "^$target:" "$wt/Makefile"; then
  echo "eval-ab: 对照提交没有 make $target，改用 make eval" >&2
  base_target=eval
fi
# 两边的评测因回归以非零状态结束是预期的：只看它们写出的报告。
make -C "$wt" "$base_target" EVAL_FLAGS="$flags -out $(printf %q "$out/base")" ||
  echo "eval-ab: 对照提交的评测以非零状态结束" >&2
make -C "$root" "$target" EVAL_FLAGS="$flags -out $(printf %q "$out/current")" ||
  echo "eval-ab: 当前代码的评测以非零状态结束" >&2

status=0
./bin/yanshi eval-ab -base "$out/base" -current "$out/current" -base-commit "$base" >"$out/ab.md" || status=$?
cat "$out/ab.md"
echo "eval-ab: 归类 $out/ab.md" >&2
exit $status
