#!/usr/bin/env bash
# 扩容压测编排：全新数据库 + P 个 serve 进程（每个 W 个 Worker，开启鉴权），
# 运行 yanshi bench，并抓取各进程的 /metrics。
#
#   P=2 W=16 S=64 DURATION=30s scripts/bench.sh
#   RATE=30 WARMUP=5s DURATION=20s scripts/bench.sh
#   RATE>0 按固定速率发出请求，每个请求独立准备会话和订阅。默认 RATE=0 使用 S 个闭环会话。
#   runs/s 按窗口内完成的成功请求计数。结合窗口结束时未完成数、迟发数和收尾时间判断是否积压。
#   FAULT_AFTER=10 ...   压测开始 10 秒后 kill -9 最后一个进程（故障实验）
#   API=1 ...            只有第一个进程对外提供 API（其余 -workers 但不接客户端）
#   POOL=40 ...          每个进程的数据库连接池上限（默认 pgx：max(4, CPU 数)）
#   S=0 ...              空闲实验：不施加负载，只观察 DURATION 内空闲 Worker 的数据库开销
#   QUOTA=1 ...          为业务线配置（不会触发的）配额，测量配额检查的开销
#
# 结果写入 bench-results/<时间戳>-<进程号>/，包含 bench.json、各进程 metrics 与日志。
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."

P=${P:-1} W=${W:-16} S=${S:-64} DURATION=${DURATION:-30s} TARGET=${TARGET:-bench} TARGETS=${TARGETS:-targets}
RATE=${RATE:-0} WARMUP=${WARMUP:-0s}
if [[ "$S" == 0 && "$RATE" != 0 ]]; then
  echo "error: S=0 is for idle runs only, omit S when using RATE" >&2
  exit 1
fi
FAULT_AFTER=${FAULT_AFTER:-} API=${API:-$P}
if [[ ! "$P" =~ ^[1-9][0-9]*$ || ! "$API" =~ ^[1-9][0-9]*$ ]] || (( API > P )); then
  echo "error: expected 1 <= API <= P" >&2
  exit 1
fi
if [ "$S" != 0 ] && [ ! -d "$TARGETS" ]; then
  echo "error: targets directory '$TARGETS' not found (set TARGETS=<dir> containing target '$TARGET')" >&2
  exit 1
fi
TS=$(date +%Y%m%d-%H%M%S)-$$
OUT=bench-results/$TS
DB=bench_${TS//-/_}
mkdir -p bench-results
mkdir "$OUT"

make build >/dev/null
make deps-up >/dev/null 2>&1
KEYDIR=$(mktemp -d)
pids=() servers=()
created=false
cleanup() {
  if [[ -n "${fault_pid:-}" ]]; then kill "$fault_pid" 2>/dev/null || true; fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$KEYDIR"
  if [[ "$created" == true ]]; then
    docker compose exec -T postgres dropdb -U yanshi "$DB" || echo "error: cleanup failed for $DB" >&2
  fi
}
trap cleanup EXIT
docker compose exec -T postgres createdb -U yanshi "$DB"
created=true
docker compose exec -T postgres psql -q -U yanshi -d "$DB" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null
DSN="postgres://yanshi:yanshi@127.0.0.1:54329/$DB?sslmode=disable${POOL:+&pool_max_conns=$POOL}"

(cd "$KEYDIR" && "$OLDPWD/bin/yanshi" keygen -business-line bench >/dev/null)
if [ -n "${QUOTA:-}" ]; then
  # 配额足够大、不会触发，只测量每次模型调用前检查配额的开销。
  printf 'quota:\n  monthly: 1000000\n  end_user_daily: 1000\n' >> "$KEYDIR/businesslines/bench.yaml"
fi
# 各进程只在本次压测期间共享临时凭据。
YANSHI_PEER_TOKEN=$(openssl rand -hex 32)
YANSHI_SESSION_KEY_SECRET=$(openssl rand -hex 32)
export YANSHI_PEER_TOKEN YANSHI_SESSION_KEY_SECRET
for i in $(seq 0 $((P - 1))); do
  ./bin/yanshi serve -storage postgres -pg-dsn "$DSN" -auth jwt -businesslines "$KEYDIR/businesslines" \
    -targets "$TARGETS" \
    -addr 127.0.0.1:$((18300 + i)) -peer-addr 127.0.0.1:$((18400 + i)) -workers "$W" >"$OUT/serve-$i.log" 2>&1 &
  pids+=($!)
  if [ "$i" -lt "$API" ]; then servers+=("http://127.0.0.1:$((18300 + i))"); fi
done
deadline=$((SECONDS + 60))
for i in $(seq 0 $((P - 1))); do
  while true; do
    if ! kill -0 "${pids[$i]}" 2>/dev/null || (( SECONDS >= deadline )); then
      echo "error: serve-$i failed to start, see $OUT/serve-$i.log" >&2
      exit 1
    fi
    if curl -sf --max-time 2 "127.0.0.1:$((18300 + i))/healthz" >/dev/null; then break; fi
    sleep 0.2
  done
done

if [ -n "$FAULT_AFTER" ]; then
  victim=${pids[$((P - 1))]}
  (sleep "$FAULT_AFTER" && kill -9 "$victim" && echo "[fault] killed serve-$((P - 1)) (pid $victim) at ${FAULT_AFTER}s" >&2) &
  fault_pid=$!
fi

echo "P=$P W=$W S=$S rate=$RATE warmup=$WARMUP duration=$DURATION target=$TARGET api=${#servers[@]} → $OUT" >&2
# 只统计压测期间的语句（不含迁移与启动）。
docker compose exec -T postgres psql -q -U yanshi -d "$DB" -c "
  SELECT pg_stat_statements_reset(0, (SELECT oid FROM pg_database WHERE datname = current_database()), 0)" >/dev/null
if [ "$S" = 0 ]; then
  # 空闲实验（E3）：不施加负载，只观察空闲 Worker 的开销。
  sleep "${DURATION%s}"
  echo '{"RunsPerSecond":0,"Runs":{},"LatencyMs":null,"TTFTMs":null,"Errors":null}' >"$OUT/bench.json"
else
  ./bin/yanshi bench -servers "$(IFS=,; echo "${servers[*]}")" -sessions "$S" -duration "$DURATION" \
    -rate "$RATE" -warmup "$WARMUP" -target "$TARGET" -key "$KEYDIR/bench.key" -out "$OUT/bench.json" >/dev/null
fi

# 每类查询的次数与总耗时（只统计本次压测的数据库），以及全部语句的次数（含 begin / commit）。
docker compose exec -T postgres psql -U yanshi -d "$DB" -P pager=off -c "
  SELECT calls, round(total_exec_time::numeric) AS total_ms, round(mean_exec_time::numeric, 3) AS mean_ms,
         left(regexp_replace(query, '\s+', ' ', 'g'), 110) AS query
  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  ORDER BY calls DESC LIMIT 25" >"$OUT/queries.txt" 2>&1 || true
STATEMENTS=$(docker compose exec -T postgres psql -U yanshi -d "$DB" -Atc "
  SELECT sum(calls) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())" 2>/dev/null || echo unavailable)

for i in $(seq 0 $((P - 1))); do
  curl -sf "127.0.0.1:$((18400 + i))/metrics" >"$OUT/metrics-$i.txt" 2>/dev/null || true
done
python3 - "$OUT/bench.json" "$STATEMENTS" "$S" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1]))
done = d['Runs'].get('completed', 0)
print(f"runs/s={d['RunsPerSecond']:.1f}  runs={d['Runs']}  latency={d['LatencyMs']}  ttft_p50={d['TTFTMs'] and d['TTFTMs']['p50']}  errors={d['Errors']}")
if 'Window' in d:
    w = d['Window']
    print(f"window_completed={w['Completed']}  warmup_completed_in_window={w['CompletedFromWarmup']}  in_flight={w['InFlightAtStart']}->{w['InFlightAtEnd']}  late_starts={w['LateStarts']}  late_completions={w['LateCompletions']}  drain_ms={w['DrainMs']:.3f}")
    print(f"arrival_lag_ms={d['ArrivalLagMs']}  scheduled_latency_ms={d['ScheduledLatencyMs']}")
# 语句计数包含准备会话、预热、采样与收尾，不能直接除以采样成功数。
print(f"statements_all_phases={sys.argv[2]}")
if sys.argv[3] != "0" and not done:
    sys.exit(f"压测失败，所有采样请求均未成功，详见 {sys.argv[1]}")
EOF
