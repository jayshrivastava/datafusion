#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

if [[ $# != 2 ]]; then
  echo "Usage: $0 <worktree-with-harness.patch-applied> <output-directory>" >&2
  exit 1
fi

worktree=$(realpath "$1")
output=$(realpath -m "$2")
revision=732c2171387105f567d66a27ccc573ddc2cbe2c8
if [[ $(git -C "$worktree" rev-parse HEAD) != "$revision" ]]; then
  echo "Expected prototype revision $revision" >&2
  exit 1
fi

mkdir -p "$output/logs" "$output/criterion" "$output/tmp"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$output/target}"
export TMPDIR="$output/tmp"
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"
cpus="${EMPTY_PARTITION_CPUS:-8-15}"
cd "$worktree"

cargo test --locked --profile release-nonlto -p datafusion-physical-plan \
  --lib --no-run --message-format=json \
  > "$output/logs/build-artifacts.jsonl" 2> "$output/logs/build.log"
binary=$(python3 - "$output/logs/build-artifacts.jsonl" <<'PY'
import json, sys
for line in open(sys.argv[1]):
    item = json.loads(line)
    if (item.get("reason") == "compiler-artifact"
            and item.get("executable")
            and item["target"]["name"] == "datafusion_physical_plan"):
        print(item["executable"])
        break
else:
    sys.exit("Could not locate test executable")
PY
)

taskset -c "$cpus" env EMPTY_PARTITION_VALIDATION_JSON="$output/validation.json" \
  "$binary" \
  repartition::empty_partition_baseline_bench::empty_partition_baseline_validation \
  --exact --ignored --nocapture --test-threads=1 \
  > "$output/logs/validation.log" 2>&1

# The original sweep provides a host-specific reference, separate from Criterion.
taskset -c "$cpus" "$binary" repartition::test::bench_empty_partition_sweep \
  --exact --nocapture --test-threads=1 \
  > "$output/logs/original-sweep.log" 2>&1

for round in 1 2; do
  taskset -c "$cpus" env \
    EMPTY_PARTITION_FILTER= \
    EMPTY_PARTITION_CRITERION_DIR="$output/criterion/round$round" \
    EMPTY_PARTITION_ROUND="$round" \
    EMPTY_PARTITION_SAMPLES=30 \
    EMPTY_PARTITION_WARMUP_MS=500 \
    EMPTY_PARTITION_MEASUREMENT_MS=2000 \
    "$binary" \
    repartition::empty_partition_baseline_bench::empty_partition_baseline_criterion \
    --exact --ignored --nocapture --test-threads=1 \
    > "$output/logs/round$round.log" 2>&1
done
