# Empty-partition benchmark artifacts

These artifacts accompany `docs/range-partitioning-empty-partition-benchmark.md`.
The experiment uses Stu Hood's DataFusion prototype at
`732c2171387105f567d66a27ccc573ddc2cbe2c8` in `paradedb/datafusion`.

The recorded measurements use the exact source snapshot in `harness.patch`.
The Rust files committed with this report also include the lint fixes required
before publishing: DataFusion's `Instant` alias (the same standard-library clock
on Linux), `is_multiple_of` for pass ordering, and removal of two redundant
statistics struct updates. Follow the pinned-checkout instructions below to
reproduce the measured snapshot.

- `harness.patch` adds a private Criterion harness and correctness preflight. It
  changes no production implementation in the prototype.
- `run.sh` builds the harness, runs validation, reproduces the original sweep,
  and runs the two complete Criterion passes sequentially.
- `analyze.py` collects every case from both passes. It preserves outliers and
  writes the CSV files and compressed raw Criterion data.
- `environment.json` records the host, compiler, CPU affinity, build profile,
  revision, and hashes of the lockfile, patch, harness, and binary.
- `run-sequence.json` records the actual process sequence and timing parameters.
- `validation.json` records the 72 output-equivalence and leaf-execution checks.
- `measurements.csv` contains all 216 case/round measurements, including means,
  medians, 95% confidence intervals for the means, and iteration counts.
- `matrix.csv` contains the 108 combined cells. Its mean is the arithmetic mean
  of the two round means. Round minima/maxima are repeatability information,
  not confidence intervals.
- `comparisons.csv` gives matched full/skipping-on versus compact comparisons,
  including a separate percentage difference for each round.
- `criterion-raw.json.gz` preserves Criterion's benchmark IDs, estimates, and
  iteration counts and durations for every sample in both complete rounds.
- `summary.json` contains the combined matrix and comparisons as JSON.
- `logs/` preserves the build, correctness, original-sweep, and timing output.

To reproduce on Linux, use an isolated checkout of the exact prototype commit,
apply `harness.patch`, and run the scripts. Set `EMPTY_PARTITION_CPUS` to eight
available CPUs on your host; the recorded run used `8-15`. All cases use eight
Tokio worker threads. Keep other builds and benchmarks off those CPUs.

```bash
git fetch https://github.com/paradedb/datafusion.git 732c2171387105f567d66a27ccc573ddc2cbe2c8
git worktree add --detach /path/to/benchmark-worktree 732c2171387105f567d66a27ccc573ddc2cbe2c8
git -C /path/to/benchmark-worktree apply /path/to/artifacts/harness.patch
EMPTY_PARTITION_CPUS=8-15 bash /path/to/artifacts/run.sh \
  /path/to/benchmark-worktree /path/to/results
python3 /path/to/artifacts/analyze.py \
  /path/to/results/criterion /path/to/results/artifacts
```

The scripts use `release-nonlto`, 30 flat samples per case per pass, a 500 ms
warmup, and a requested 2 s measurement period. Criterion extends measurement
time when collecting 30 samples of a slow case requires longer. Round two
reverses fixture and case order. Arrow batch generation and plan construction
are excluded from execution timing; draining and final plan drop are included.
The separately measured build/drop covers the seven-node input tree, excluding
the terminal exchange.

The compact plan is a partition-count baseline using ordinary `Range(16)` with
the same rows as the full plan. It does not implement bounds from PR #26593.
This is a local physical-plan benchmark, not datafusion-distributed or a
multi-worker network benchmark.
