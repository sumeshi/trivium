"""Compare architecture_bench JSONL logs or row_navigation.py --measure reports."""
import argparse
import json
import math
from pathlib import Path
from statistics import median


def engine_workload(details, metrics):
    outcomes = details["cancellation_details"]
    if len(outcomes) != details["trials"]:
        raise ValueError("incomplete cancellation trials")
    latencies = [run["cancel_latency_ms"] for run in outcomes if run["cancelled"]]
    if latencies:
        metrics["cancel_latency_ms"] = median(latencies)
    early = sum(run["completed_before_request"] for run in outcomes)
    return (
        f'{Path(details["fixture"]).name} / {details["input_bytes"]} bytes / {details["trials"]} trials'
        f' / {details["rows"]} rows / {details["columns"]} columns / page size {details["page_size"]}'
        f' / sort by {details["sort_source"]} / {details["annotation_workload"]} annotated'
        f' / cancel at {details["request_after_ms"]} ms ({len(latencies)} cancelled, {early} finished early)'
        f' / SHA-256 {details["source_sha256"]}'
    )


def read(path):
    text = path.read_text(encoding="utf-8")
    records = {}
    try:
        report = json.loads(text)
    except json.JSONDecodeError:
        report = None
    if report is not None:
        if not isinstance(report, dict) or not report.get("passed") or not report.get("results"):
            raise ValueError(f"{path}: expected a successful navigation report")
        for run in report["results"]:
            if not run.get("metrics"):
                raise ValueError(f"{path}: run row_navigation.py with --measure")
            key = f'{report["platform"]} / {run["rows"]} rows'
            if key in records:
                raise ValueError(f"{path}: duplicate navigation scenario")
            records[key] = run["metrics"]
        return records

    metrics = None
    for line in text.splitlines():
        value = json.loads(line)
        if "fixture" in value:
            if metrics is not None:
                raise ValueError(f"{path}: incomplete fixture")
            details = value
            metrics = {}
        elif metrics is None:
            raise ValueError(f"{path}: missing fixture header")
        elif value.get("operation") == "complete":
            key = engine_workload(details, metrics)
            if key in records:
                raise ValueError(f"{path}: duplicate fixture")
            if value.get("peak_rss_kib") is not None:
                metrics["peak_rss_mib"] = value["peak_rss_kib"] / 1024
            records[key] = metrics
            metrics = None
        elif "operation" in value:
            metric = value["operation"] + "_ms"
            if value["n"] != details["trials"] or metric in metrics:
                raise ValueError(f"{path}: inconsistent or repeated metric {metric}")
            metrics[metric] = value["median_ms"]
        else:
            details.update(value)
    if not records or metrics is not None:
        raise ValueError(f"{path}: incomplete benchmark")
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path)
    parser.add_argument("--max-regression", type=float, metavar="PERCENT",
                        help="Exit 1 if any metric exceeds the first log by more than this percent")
    args = parser.parse_args()
    limit = args.max_regression
    if limit is not None and (len(args.logs) < 2 or not math.isfinite(limit) or limit < 0):
        parser.error("a regression check requires two or more logs and a non-negative percentage")
    try:
        builds = [read(path) for path in args.logs]
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
    baseline = builds[0]
    for build in builds[1:]:
        if build.keys() != baseline.keys() or any(build[k].keys() != baseline[k].keys() for k in baseline):
            parser.error("workloads or metrics differ between logs")
    failed = False
    for key, metrics in baseline.items():
        print(f"\n{key}\n")
        print("| metric | " + " | ".join(str(path) for path in args.logs) + " |")
        print("|---|" + "---:|" * len(builds))
        for name, base in metrics.items():
            cells = [f"{base:.2f}"]
            for build in builds[1:]:
                value = build[key][name]
                change = f" ({(value / base - 1) * 100:+.1f}%)" if base else ""
                exceeded = limit is not None and value > base * (1 + limit / 100)
                failed |= exceeded
                cells.append(f"{value:.2f}{change}" + (" FAIL" if exceeded else ""))
            print(f"| {name} | " + " | ".join(cells) + " |")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
