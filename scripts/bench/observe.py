"""只采集本机压测进程的资源总量。丢弃标签和未列出的指标。"""

import http.client
import json
import math
import sys
import time

METRICS = frozenset(
    """
    go_goroutines go_memstats_heap_inuse_bytes go_memstats_heap_alloc_bytes
    go_memstats_alloc_bytes_total go_memstats_mallocs_total
    go_gc_duration_seconds_count go_gc_duration_seconds_sum
    go_memstats_heap_objects process_resident_memory_bytes process_cpu_seconds_total
    process_open_fds yanshi_db_pool_acquired_conns yanshi_db_pool_max_conns
    yanshi_db_pool_acquire_seconds_total yanshi_db_pool_acquires_total
    yanshi_db_pool_waited_acquires_total yanshi_queue_ready
    yanshi_queue_oldest_wait_seconds yanshi_effect_reconcile_oldest_seconds
    yanshi_effect_reconcile_pending yanshi_effect_reconcile_unknown
    yanshi_session_load_events_sum yanshi_session_load_events_count
    yanshi_event_relay_unavailable yanshi_event_relay_published_total
    yanshi_event_relay_delay_seconds_sum yanshi_event_relay_delay_seconds_count
    yanshi_push_dropped_total
    """.split()
)


def selected(raw):
    result = {}
    for line in raw.decode("utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        sample, _, number = line.rpartition(" ")
        name = sample.partition("{")[0]
        if name not in METRICS:
            continue
        value = float(number)
        if not math.isfinite(value):
            raise ValueError("invalid sample")
        previous = result.get(name, 0)
        result[name] = max(previous, value) if name.endswith("_oldest_wait_seconds") else previous + value
    if "go_goroutines" not in result:
        raise ValueError("missing runtime metrics")
    return result


def scrape(index):
    conn = http.client.HTTPConnection("127.0.0.1", 18400 + index, timeout=2)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        if response.status != 200:
            return None
        return selected(response.read())
    except (OSError, ValueError, http.client.HTTPException):
        return None
    finally:
        conn.close()


def observe(servers, interval):
    due = time.monotonic()
    while True:
        for index in range(servers):
            row = {"unix_ms": time.time_ns() // 1_000_000, "server": index, "values": scrape(index)}
            print(json.dumps(row, separators=(",", ":")), flush=True)
        due += interval
        if due <= time.monotonic():
            due = time.monotonic() + interval
        time.sleep(max(0, due - time.monotonic()))


if __name__ == "__main__":
    observe(int(sys.argv[1]), int(sys.argv[2]))
