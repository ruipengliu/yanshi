"""按给定预算检查单次稳态回显结果。只报告有界数值，不输出原始配置、URL 或错误样本。"""

import argparse
import json
import math
import re
from datetime import datetime
from pathlib import Path
from typing import NamedTuple


class Target(NamedTuple):
    rate: int
    seconds: int
    min_success: float
    p99_ms: float
    p999_ms: float


def require(valid, reason):
    if not valid:
        raise ValueError(reason)


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def count(value):
    require(type(value) is int and value >= 0, "invalid count")
    return value


def queue_counts(lines, budget_ms):
    # 只认本机回显的交互队列和实际导出的桶边界。累计口径包含预热，不对桶内分布做插值。
    require(number(budget_ms) and budget_ms > 0, "invalid queue budget")
    prefix = 'yanshi_queue_wait_seconds_bucket{priority="interactive",queue="sessions",le="'
    counts = {}
    for line in lines:
        if not line.startswith(prefix):
            continue
        bound, sep, raw = line[len(prefix):].partition('"} ')
        limit = float(bound)
        n = float(raw)
        require(sep and limit > 0 and limit not in counts and number(n) and n.is_integer(),
                "invalid queue histogram")
        counts[limit] = int(n)
    within, total = counts.get(budget_ms / 1000), counts.get(math.inf)
    require(within is not None and total and [counts[k] for k in sorted(counts)] == sorted(counts.values()),
            "incomplete or inconsistent queue histogram")
    return within, total


def sampled_rss(lines, interval, seconds, window_start):
    require(0 < interval <= seconds, "invalid sample interval")
    require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)",
                         window_start), "invalid window start")
    start = datetime.fromisoformat(window_start.replace("Z", "+00:00")).timestamp() * 1000
    end = start + seconds * 1000
    first = previous = measured_first = measured_last = None
    peak = 0
    for line in lines:
        row = json.loads(line)
        now = count(row["unix_ms"])
        require(isinstance(row["values"], dict), "missing RSS sample")
        rss = row["values"]["process_resident_memory_bytes"]
        require(count(row["server"]) == 0 and number(rss) and rss > 0, "invalid RSS sample")
        if previous is None:
            first = now
        else:
            require(0 < now - previous <= 1500 * interval, "gap in RSS samples")
        if start <= now < end:
            if measured_first is None:
                measured_first = now
            measured_last = now
        peak = max(peak, rss)
        previous = now
    require(first is not None and previous - first >= (seconds - interval) * 1000, "short RSS series")
    # 保留建连、预热和排空阶段的峰值，但窗口外的样本不能代替正式测量。
    require(measured_first is not None and measured_first - start <= 1500 * interval
            and end - measured_last <= 1500 * interval, "RSS series misses the measurement window")
    return peak


def check_resources(directory, config, result, report, queue_ms, rss_mib):
    if queue_ms is None and rss_mib is None:
        return
    require(config["processes"] == "1", "resource gates require one process")
    if queue_ms is not None:
        with (directory / "metrics-0.txt").open(encoding="utf-8") as lines:
            within, total = queue_counts(lines, queue_ms)
        require(total >= result["completed"], "insufficient queue observations")
        result.update(queue_within_budget=within, queue_claims=total)
        if 100 * within < 99 * total:
            result["missed"].append("queue_p99")
    if rss_mib is not None:
        require(number(rss_mib) and rss_mib > 0, "invalid RSS budget")
        with (directory / "resources.jsonl").open(encoding="utf-8") as lines:
            peak = sampled_rss(lines, int(config["sample_every_seconds"]), report["Seconds"], report["WindowStart"])
        result["sampled_rss_mib"] = peak / 2**20
        if result["sampled_rss_mib"] > rss_mib:
            result["missed"].append("sampled_rss")


def evaluate(target, config, database, report):
    require(
        count(target.rate) and count(target.seconds)
        and all(number(n) for n in target[2:])
        and 0 < target.min_success <= 1
        and 0 < target.p99_ms <= target.p999_ms,
        "invalid target",
    )
    require(re.fullmatch("[a-f0-9]{64}", config["binary_sha256"]), "invalid binary fingerprint")
    require(
        all(database[k] == "on" for k in ("fsync", "synchronous_commit", "full_page_writes")),
        "unexpected durability settings",
    )
    params = report["Parameters"]
    sessions = count(report["Sessions"])
    configured_users = int(config["end_users"])
    users = count(params["Users"])
    require(
        config["fixture"] == "echo"
        and config["reuse"] == "1" and params["ReuseSessions"] is True
        and report["SuccessEvent"] == config["success_event"] == "first_output_delivered"
        and params["Authenticated"] is True and params["Target"] == "bench"
        and config["fault_after_seconds"] == ""
        and number(params["BurstRate"]) and float(config["burst_rate"]) == params["BurstRate"] == 0
        and number(params["Rate"]) and float(config["rate"]) == params["Rate"] == target.rate
        and number(report["Seconds"]) and report["Seconds"] == target.seconds
        and int(config["sessions"]) == count(params["Sessions"]) == sessions == count(report["ReadySessions"])
        and 0 < users <= sessions and users == (configured_users or sessions),
        "workload mismatch or incomplete setup",
    )
    # 计划口径与实际开始、完成时刻独立。拒绝和客户端容量不足仍计入分母。
    w, runs = report["Window"], report["Runs"]
    planned, completed = count(w["Planned"]), count(runs.get("completed", 0))
    limited = count(w["ClientLimited"])
    require(
        planned == sum(count(n) for n in runs.values()) == target.rate * target.seconds
        and limited == runs.get("client_capacity", 0)
        and not any(n for k, n in runs.items() if k.startswith("setup_")),
        "inconsistent scheduled arrivals",
    )
    early = count(w["StartedFromWarmup"])
    entered, left = count(w["Started"]), count(w["Completed"])
    start, end = count(w["InFlightAtStart"]), count(w["InFlightAtEnd"])
    require(
        max(start, end) <= sessions
        and early <= entered
        and entered - early + count(w["LateStarts"]) + limited == planned
        and count(w["CompletedFromWarmup"]) <= min(left, early + start)
        and left - w["CompletedFromWarmup"] + count(w["LateCompletions"]) == completed
        and w["LateCompletions"] <= end + w["LateStarts"]
        and start + entered - left - count(w["Failed"]) == end
        and number(w["DrainMs"]),
        "inconsistent window accounting",
    )
    success = completed / planned
    require(number(report["SuccessRate"]) and report["SuccessRate"] == success, "invalid success rate")
    missed = ["success"] if success < target.min_success else []
    latencies = report["ScheduledLatencyMs"]
    p99 = p999 = None
    if completed:
        p99, p999 = latencies["p99"], latencies["p99.9"]
        require(number(p99) and number(p999) and p99 <= p999, "invalid scheduled latency")
    if p99 is None or p99 > target.p99_ms:
        missed.append("p99")
    if p999 is None or p999 > target.p999_ms:
        missed.append("p99.9")
    return {
        "binary_sha256": config["binary_sha256"],
        "sessions": sessions,
        "users": users,
        "planned": planned,
        "completed": completed,
        "success": success,
        "client_limited": limited,
        "p99_ms": p99,
        "p999_ms": p999,
        "in_flight_end": end,
        "drain_ms": w["DrainMs"],
        "retries": count(w["Retries"]),
        "missed": missed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--min-success", type=float, required=True)
    parser.add_argument("--p99-ms", type=float, required=True)
    parser.add_argument("--p999-ms", type=float, required=True)
    parser.add_argument("--queue-p99-ms", type=float, help="单进程交互排队预算，需匹配直方图桶边界")
    parser.add_argument("--sampled-rss-mib", type=float, help="单进程 RSS 采样上限")
    args = vars(parser.parse_args())
    directory = args.pop("directory")
    queue_ms, rss_mib = args.pop("queue_p99_ms"), args.pop("sampled_rss_mib")
    try:
        stats = [json.loads((directory / f"{file}.json").read_text(encoding="utf-8"))
                 for file in ("manifest", "database", "bench")]
        result = evaluate(Target(**args), *stats)
        check_resources(directory, stats[0], result, stats[2], queue_ms, rss_mib)
    except (OSError, KeyError, TypeError, AttributeError, ValueError, OverflowError, RecursionError):
        parser.error("缺少稳态压测证据，配置与目标不符或统计结果不一致")
    print(json.dumps(result, allow_nan=False))
    return 1 if result["missed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
