"""Turn raw benchmark runs into the report table (no Spark import, the web app uses it too).

Speedup    = T1 / Tn   (T1 = time with the smallest cluster, normally 1 worker)
Efficiency = Speedup / (n / n_base)   -> Speedup / n when the baseline is 1 worker
"""
import csv
import io
import statistics


def aggregate(runs):
    """runs: [{"task": str, "workers": int, "run": int, "seconds": float}, ...]"""
    groups = {}
    for r in runs:
        if r.get("seconds") is None or r.get("warmup") or r.get("status") == "failed":
            continue
        groups.setdefault((r["task"], int(r["workers"])), []).append(float(r["seconds"]))
    table = []
    for task in sorted({t for t, _ in groups}):
        sizes = sorted(n for t, n in groups if t == task)
        base_n = sizes[0]
        base_time = statistics.median(groups[(task, base_n)])
        for n in sizes:
            times = groups[(task, n)]
            median = statistics.median(times)
            speedup = base_time / median if median else None
            efficiency = speedup / (n / base_n) if speedup else None
            table.append({
                "task": task, "workers": n, "runs": len(times),
                "mean_seconds": round(statistics.mean(times), 2),
                "median_seconds": round(median, 2),
                "min_seconds": round(min(times), 2), "max_seconds": round(max(times), 2),
                "speedup": round(speedup, 3) if speedup else None,
                "efficiency": round(efficiency, 3) if efficiency else None,
                "baseline_workers": base_n,
            })
    return table


HEADER = ["task", "workers", "runs", "mean_seconds", "median_seconds", "min_seconds",
          "max_seconds", "speedup", "efficiency", "baseline_workers"]


def to_csv(table):
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(HEADER)
    for row in table:
        writer.writerow([row.get(h) for h in HEADER])
    return buf.getvalue()
