#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect Criterion results without discarding outliers or rounding raw data."""

import argparse
import csv
import gzip
import json
import re
import statistics
from pathlib import Path


def collect(criterion_root):
    records = []
    raw = []
    case_pattern = re.compile(
        r"n(?P<n>\d+)_(?P<placement>interleaved|contiguous)_"
        r"(?P<keys>cyclic|shuffled)_(?P<shape>compact|full)_"
        r"(?P<skipping>na|off|on)"
    )
    for round_number in (1, 2):
        paths = sorted((criterion_root / f"round{round_number}").glob("**/new/estimates.json"))
        if len(paths) != 108:
            raise ValueError(f"Round {round_number}: expected 108 cases; found {len(paths)}")
        for path in paths:
            estimates = json.loads(path.read_text())
            benchmark = json.loads(path.with_name("benchmark.json").read_text())
            sample = json.loads(path.with_name("sample.json").read_text())
            assert sample["sampling_mode"] == "Flat", (path, sample["sampling_mode"])
            assert len(sample["times"]) == len(sample["iters"]) == 30, path
            assert all(value > 0 for value in sample["times"] + sample["iters"]), path
            match = case_pattern.fullmatch(benchmark["value_str"])
            if not match:
                raise ValueError(benchmark)
            fields = match.groupdict()
            n = int(fields.pop("n"))
            record = {
                "round": round_number,
                "global_partitions": n,
                **fields,
                "input_partitions": 16 if fields["shape"] == "compact" else n,
                "metric": benchmark["function_id"],
                "mean_ms": estimates["mean"]["point_estimate"] / 1e6,
                "mean_ci95_low_ms": estimates["mean"]["confidence_interval"]["lower_bound"] / 1e6,
                "mean_ci95_high_ms": estimates["mean"]["confidence_interval"]["upper_bound"] / 1e6,
                "median_ms": estimates["median"]["point_estimate"] / 1e6,
                "sample_count": len(sample["times"]),
                "measured_iterations": sum(sample["iters"]),
            }
            records.append(record)
            raw.append({"record": record, "benchmark": benchmark, "estimates": estimates, "sample": sample})
    return records, raw


def aggregate(records):
    grouping = {}
    key_fields = ["global_partitions", "placement", "keys", "shape", "skipping", "metric"]
    for record in records:
        key = tuple(record[name] for name in key_fields)
        grouping.setdefault(key, []).append(record)
    combined = []
    for key, values in sorted(grouping.items()):
        values.sort(key=lambda value: value["round"])
        assert [value["round"] for value in values] == [1, 2]
        means = [value["mean_ms"] for value in values]
        combined.append({
            **dict(zip(key_fields, key)),
            "input_partitions": values[0]["input_partitions"],
            "mean_ms": statistics.mean(means),
            "round1_mean_ms": means[0],
            "round2_mean_ms": means[1],
            "round_min_ms": min(means),
            "round_max_ms": max(means),
            "round_spread_pct": (max(means) / min(means) - 1) * 100,
        })
    return combined


def comparisons(combined):
    result = []
    by_case = {
        (r["global_partitions"], r["placement"], r["keys"], r["metric"], r["shape"], r["skipping"]): r
        for r in combined
    }
    for key, full in by_case.items():
        n, placement, keys, metric, shape, skipping = key
        if shape != "full" or skipping != "on":
            continue
        for baseline_skipping in ("off", "on"):
            compact = by_case[(n, placement, keys, metric, "compact", baseline_skipping)]
            paired = [
                (full[f"round{round_number}_mean_ms"] / compact[f"round{round_number}_mean_ms"] - 1) * 100
                for round_number in (1, 2)
            ]
            result.append({
                "global_partitions": n, "placement": placement, "keys": keys, "metric": metric,
                "baseline_skipping": baseline_skipping,
                "compact_mean_ms": compact["mean_ms"], "full_skipping_mean_ms": full["mean_ms"],
                "delta_ms": full["mean_ms"] - compact["mean_ms"],
                "delta_pct": (full["mean_ms"] / compact["mean_ms"] - 1) * 100,
                "round1_delta_pct": paired[0], "round2_delta_pct": paired[1],
            })
    return result


def write_csv(path, records):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("criterion_root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    records, raw = collect(args.criterion_root)
    combined = aggregate(records)
    compared = comparisons(combined)
    write_csv(args.output / "measurements.csv", records)
    write_csv(args.output / "matrix.csv", combined)
    write_csv(args.output / "comparisons.csv", compared)
    (args.output / "summary.json").write_text(json.dumps({"matrix": combined, "comparisons": compared}, indent=2) + "\n")
    payload = json.dumps(raw, separators=(",", ":")).encode()
    (args.output / "criterion-raw.json.gz").write_bytes(gzip.compress(payload, mtime=0))
    print(f"Collected {len(records)} round/case results, {len(combined)} combined cells.")
    for comparison in compared:
        if (comparison["global_partitions"] == 1600
                and comparison["placement"] == "interleaved"
                and comparison["keys"] == "cyclic"):
            print(json.dumps(comparison))


if __name__ == "__main__":
    main()
