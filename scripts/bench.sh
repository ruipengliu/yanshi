#!/usr/bin/env bash
# 扩容压测编排：全新数据库 + P 个 serve 进程（每个 W 个 Worker，开启鉴权），
# 运行 yanshi bench，并抓取各进程的 /metrics。
#
#   P=2 W=16 S=64 DURATION=30s scripts/bench.sh
#   RATE=30 WARMUP=5s DURATION=20s scripts/bench.sh
#   RATE=150 REUSE=1 S=256 WARMUP=5s DURATION=30m scripts/bench.sh
#   RATE=150 BURST_RATE=300 BURST_DURATION=5m REUSE=1 S=512 WARMUP=5s DURATION=7m scripts/bench.sh
#   RATE>0 独立准备每次到达的会话与订阅。REUSE=1 固定使用 S 个，不等待空闲会话。
#   END_USERS=1 将所有会话分给同一终端用户。默认 0 表示每条会话独立用户。
#   默认 RATE=0 使用 S 个闭环会话。未指定 TARGETS 时只使用本地回显，按首条公开回复计数。
#   EVENT=execution_done 切换为公开执行终态。ADMIT 设置每条业务线的就绪上限。
#   runs/s 按窗口内完成的成功请求计数。结合窗口结束时未完成数、迟发数和收尾时间判断是否积压。
#   FAULT_AFTER=10 ...   压测开始 10 秒后 kill -9 最后一个进程（故障实验）
#   API=1 ...            只有第一个进程对外提供 API（其余 -workers 但不接客户端）
#   POOL=40 ...          每个进程的数据库连接池上限（默认 pgx：max(4, CPU 数)）
#   S=0 ...              空闲实验：不施加负载，只观察 DURATION 内空闲 Worker 的数据库开销
#   SAMPLE_EVERY=5 ...   每隔指定秒数采集一次进程资源与排队总量，0 关闭
#   QUOTA=1 ...          为业务线配置（不会触发的）配额，测量配额检查的开销
#
# 结果写入 bench-results/<时间戳>-<进程号>/，包含 bench.json、各进程 metrics 与日志。
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."

P=${P:-1} W=${W:-16} S=${S:-64} DURATION=${DURATION:-30s} TARGET=${TARGET:-bench} TARGETS=${TARGETS:-}
END_USERS=${END_USERS:-0}
RATE=${RATE:-0} WARMUP=${WARMUP:-0s} REUSE=${REUSE:-0} ADMIT=${ADMIT:-0}
BURST_RATE=${BURST_RATE:-0} BURST_DURATION=${BURST_DURATION:-0s}
EVENT=${EVENT:-} RUN_TIMEOUT=${RUN_TIMEOUT:-2m} SAMPLE_EVERY=${SAMPLE_EVERY:-5}
if [[ ! "$END_USERS" =~ ^(0|[1-9][0-9]*)$ ]] || [[ "$S" == 0 && "$END_USERS" != 0 ]]; then
  echo "error: END_USERS must be a non-negative integer and zero for idle tests" >&2
  exit 1
fi
if [[ ! "$SAMPLE_EVERY" =~ ^(0|[1-9][0-9]*)$ ]]; then
  echo "error: SAMPLE_EVERY must be a nonnegative integer" >&2
  exit 1
fi
if [[ -n "${POOL:-}" && ! "$POOL" =~ ^[1-9][0-9]*$ ]]; then
  echo "error: POOL must be a positive integer" >&2
  exit 1
fi
if [[ "$S" == 0 && ( "$RATE" != 0 || "$BURST_RATE" != 0 || "$BURST_DURATION" != 0s ) ]]; then
  echo "error: S=0 is for idle runs only, omit S when using RATE" >&2
  exit 1
fi
FAULT_AFTER=${FAULT_AFTER:-} API=${API:-$P}
if [[ ! "$P" =~ ^[1-9][0-9]*$ || ! "$API" =~ ^[1-9][0-9]*$ ]] || (( API > P )); then
  echo "error: expected 1 <= API <= P" >&2
  exit 1
fi
if [[ -z "$TARGETS" && "$TARGET" != bench && "$S" != 0 ]]; then
  echo "error: provide TARGETS when selecting a custom target" >&2
  exit 1
fi
if [[ -n "$TARGETS" && ! -d "$TARGETS" ]]; then
  echo "error: targets directory '$TARGETS' not found (set TARGETS=<dir> containing target '$TARGET')" >&2
  exit 1
fi
TS=$(date +%Y%m%d-%H%M%S)-$$
OUT=bench-results/$TS
DB=bench_${TS//-/_}
mkdir -p bench-results
mkdir "$OUT"

KEYDIR=$(mktemp -d)
BIN="$KEYDIR/yanshi"
pids=() servers=()
created=false
stop_observer() {
  if [[ -n "${observer_pid:-}" ]]; then
    kill "$observer_pid" 2>/dev/null || true
    wait "$observer_pid" 2>/dev/null || true
    observer_pid=
  fi
}
cleanup() {
  stop_observer
  if [[ -n "${fault_pid:-}" ]]; then kill "$fault_pid" 2>/dev/null || true; fi
  if [[ -n "${echo_pid:-}" ]]; then kill "$echo_pid" 2>/dev/null || true; fi
  for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$KEYDIR"
  if [[ "$created" == true ]]; then
    docker compose exec -T postgres dropdb -U yanshi "$DB" || echo "error: cleanup failed for $DB" >&2
  fi
}
trap cleanup EXIT
go build -o "$BIN" ./cmd/yanshi
make deps-up >/dev/null

# 不让当前终端的服务配置把压测引到其他集群或外部回调。
for name in "${!YANSHI_@}"; do unset "$name"; done
fixture=configured
if [[ -z "$TARGETS" && "$S" != 0 ]]; then
  fixture=echo
  TARGETS="$KEYDIR/targets"
  mkdir "$TARGETS"
  "$BIN" bench echo >"$TARGETS/bench.yaml" 2>"$OUT/echo.log" &
  echo_pid=$!
  deadline=$((SECONDS + 15))
  until grep -q 'streaming: true' "$TARGETS/bench.yaml" 2>/dev/null; do
    if ! kill -0 "$echo_pid" 2>/dev/null || (( SECONDS >= deadline )); then
      echo "error: local bench echo did not start" >&2
      exit 1
    fi
    sleep 0.05
  done
  EVENT=${EVENT:-first_output_delivered}
fi
EVENT=${EVENT:-execution_done}
docker compose exec -T postgres createdb -U yanshi "$DB"
created=true
docker compose exec -T postgres psql -q -U yanshi -d "$DB" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null
DSN="postgres://yanshi:yanshi@127.0.0.1:54329/$DB?sslmode=disable${POOL:+&pool_max_conns=$POOL}"

(cd "$KEYDIR" && "$BIN" keygen -business-line bench >/dev/null)
if [ -n "${QUOTA:-}" ]; then
  # 配额足够大、不会触发，只测量每次模型调用前检查配额的开销。
  printf 'quota:\n  monthly: 1000000\n  end_user_daily: 1000\n' >> "$KEYDIR/businesslines/bench.yaml"
fi
# 各进程只在本次压测期间共享临时凭据。
YANSHI_PEER_TOKEN=$(openssl rand -hex 32)
YANSHI_SESSION_KEY_SECRET=$(openssl rand -hex 32)
export YANSHI_PEER_TOKEN YANSHI_SESSION_KEY_SECRET
for i in $(seq 0 $((P - 1))); do
  cfg="$OUT/serve-$i.yaml"
  cat >"$cfg" <<EOF
version: 2
profile: local
runtime:
  addr: "127.0.0.1:$((18300 + i))"
  peer_addr: "127.0.0.1:$((18400 + i))"
  workers:
    count: $W
sources:
  targets:
    provider: file
    config:
      dirs: ["$TARGETS"]
  businesslines:
    provider: file
    config:
      dir: "$KEYDIR/businesslines"
strategies:
  storage:
    provider: postgres
    config:
      dsn: "$DSN"
  auth:
    provider: jwt
  admission:
    provider: queue
    config:
      max_ready: $ADMIT
EOF
  "$BIN" serve -config "$cfg" >"$OUT/serve-$i.log" 2>&1 &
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

# 记录二进制指纹和非敏感的负载参数，不写入连接串、进程环境、密钥或目标目录。
python3 - "$BIN" "$P" "$W" "$API" "${POOL:-}" "$S" "$RATE" "$BURST_RATE" "$BURST_DURATION" "$REUSE" "$WARMUP" "$DURATION" "$RUN_TIMEOUT" "$EVENT" \
  "$ADMIT" "$FAULT_AFTER" "$SAMPLE_EVERY" "$fixture" "${QUOTA:+1}" "$END_USERS" >"$OUT/manifest.json" <<'PYTHON'
import hashlib, json, platform, sys
with open(sys.argv[1], "rb") as binary:
    digest = hashlib.sha256(binary.read()).hexdigest()
keys = "processes workers_per_process api_processes pool_max_per_process sessions rate burst_rate burst_duration reuse warmup duration run_timeout success_event admission_max_ready fault_after_seconds sample_every_seconds fixture quota end_users"
args = dict(zip(keys.split(), sys.argv[2:], strict=True))
args.update(binary_sha256=digest, os=platform.system(), arch=platform.machine())
print(json.dumps(args, indent=2))
PYTHON

echo "P=$P W=$W S=$S end_users=$END_USERS rate=$RATE burst=$BURST_RATE/$BURST_DURATION warmup=$WARMUP duration=$DURATION reuse=$REUSE event=$EVENT admission=$ADMIT target=$TARGET api=${#servers[@]} → $OUT" >&2
# 只统计压测期间的语句（不含迁移与启动）。
docker compose exec -T postgres psql -q -U yanshi -d "$DB" -v ON_ERROR_STOP=1 -c "
  SELECT pg_stat_statements_reset(0, (SELECT oid FROM pg_database WHERE datname = current_database()), 0)" >/dev/null
if [[ "$SAMPLE_EVERY" != 0 ]]; then
  python3 -B scripts/bench/observe.py "$P" "$SAMPLE_EVERY" >"$OUT/resources.jsonl" &
  observer_pid=$!
fi
if [ -n "$FAULT_AFTER" ]; then
  victim=${pids[$((P - 1))]}
  (sleep "$FAULT_AFTER" && kill -9 "$victim" && echo "[fault] killed serve-$((P - 1)) (pid $victim) at ${FAULT_AFTER}s" >&2) &
  fault_pid=$!
fi

if [ "$S" = 0 ]; then
  # 空闲实验（E3）：不施加负载，只观察空闲 Worker 的开销。
  sleep "${DURATION%s}"
  echo '{"RunsPerSecond":0,"Runs":{},"LatencyMs":null,"TTFTMs":null,"Errors":null}' >"$OUT/bench.json"
else
  "$BIN" bench -servers "$(IFS=,; echo "${servers[*]}")" -sessions "$S" -users "$END_USERS" -duration "$DURATION" \
    -rate "$RATE" -burst-rate "$BURST_RATE" -burst-duration "$BURST_DURATION" -warmup "$WARMUP" -reuse-sessions="$REUSE" -success-event "$EVENT" -run-timeout "$RUN_TIMEOUT" \
    -target "$TARGET" -key "$KEYDIR/bench.key" -out "$OUT/bench.json" >/dev/null
fi

if [[ -n "${observer_pid:-}" ]] && ! kill -0 "$observer_pid" 2>/dev/null; then
  echo "error: resource sampler terminated prematurely" >&2
  exit 1
fi
stop_observer

# 只统计顶层调用，避免重复累计过程和触发器的内部语句。仅输出指纹和计数。
# 统计包括准备、预热、采样和排空。
docker compose exec -T postgres psql -XqAt -v ON_ERROR_STOP=1 -U yanshi -d "$DB" -c "
  SELECT json_build_object(
    'server_version',current_setting('server_version'),'fsync',current_setting('fsync'),
    'synchronous_commit',current_setting('synchronous_commit'),
    'full_page_writes',current_setting('full_page_writes'),
    'shared_buffers',current_setting('shared_buffers'),
    'max_wal_size',current_setting('max_wal_size'),'wal_compression',current_setting('wal_compression'),
    'wal_sync_method',current_setting('wal_sync_method'),'statement_scope','top_level',
    'calls',sum(calls),'wal_bytes',sum(wal_bytes),'wal_records',sum(wal_records),
    'wal_fpi',sum(wal_fpi),'temp_blks_written',sum(temp_blks_written),
    'shared_blks_read',sum(shared_blks_read),'shared_blks_hit',sum(shared_blks_hit),
    'shared_blks_dirtied',sum(shared_blks_dirtied),'shared_blks_written',sum(shared_blks_written),
    'database_bytes',pg_database_size(current_database()),
    'session_queue',(SELECT json_build_object(
        'pending',count(*),'ready',count(since),'leased',count(*) FILTER (WHERE active),
        'oldest_ready_ms',greatest(0,round(extract(epoch FROM now()-min(since))*1000,3)))
      FROM (SELECT leased AND lease_expires > now() AS active,
              CASE WHEN leased AND lease_expires <= now() THEN lease_expires
                   WHEN NOT leased AND (parked_until IS NULL OR parked_until <= now()) THEN ready_at END AS since
            FROM work_items) AS queue),
    'pending_notifications',(SELECT count(*) FROM event_notifications))
  FROM pg_stat_statements WHERE toplevel AND dbid=(SELECT oid FROM pg_database WHERE datname=current_database())" >"$OUT/database.json"

docker compose exec -T postgres psql -Xq -v ON_ERROR_STOP=1 -U yanshi -d "$DB" -P pager=off -c "
  SELECT queryid,calls,round(total_exec_time::numeric) AS total_ms,
         round(mean_exec_time::numeric,3) AS mean_ms,wal_bytes,shared_blks_read,shared_blks_written,temp_blks_written
  FROM pg_stat_statements WHERE toplevel AND dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
  ORDER BY total_exec_time DESC LIMIT 25" >"$OUT/queries.txt"

for i in $(seq 0 $((P - 1))); do
  curl -sf "127.0.0.1:$((18400 + i))/metrics" >"$OUT/metrics-$i.txt" 2>/dev/null || true
done
python3 - "$OUT/bench.json" "$OUT/database.json" "$S" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1]))
done = d['Runs'].get('completed', 0)
print(f"runs/s={d['RunsPerSecond']:.1f}  runs={d['Runs']}  latency={d['LatencyMs']}  ttft_p50={d['TTFTMs'] and d['TTFTMs']['p50']}  errors={d['Errors']}")
if 'Window' in d:
    w = d['Window']
    print(f"subscriptions_ready={d['ReadySessions']}/{d['Sessions']}  planned={w['Planned']}  client_limited={w['ClientLimited']}  started={w['Started']}")
    print(f"window_completed={w['Completed']}  warmup_completed_in_window={w['CompletedFromWarmup']}  in_flight={w['InFlightAtStart']}->{w['InFlightAtEnd']}  late_starts={w['LateStarts']}  late_completions={w['LateCompletions']}  drain_ms={w['DrainMs']:.3f}")
    print(f"input_retries={w['Retries']} duplicate_receipts={w['DuplicateReceipts']}")
    for phase in d.get('Phases', []):
        print(f"{phase['Name']} planned={phase['Planned']} runs={phase['Runs']} retries={phase['Retries']} drain_ms={phase['DrainMs']:.3f} scheduled_ms={phase['ScheduledLatencyMs']}")
    print(f"arrival_lag_ms={d['ArrivalLagMs']}  scheduled_latency_ms={d['ScheduledLatencyMs']}")
# 语句计数包含准备会话、预热、采样与收尾，不能直接除以采样成功数。
db = json.load(open(sys.argv[2]))
print(f"statements_all_phases={db['calls']} wal_bytes_all_phases={db['wal_bytes']}")
print(f"session_queue_after_client={db['session_queue']} pending_notifications={db['pending_notifications']}")
if sys.argv[3] != "0" and not done:
    sys.exit(f"压测失败，所有采样请求均未成功，详见 {sys.argv[1]}")
EOF
