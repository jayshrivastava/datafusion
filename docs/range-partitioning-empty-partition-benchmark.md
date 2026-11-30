# Extra partition slots: matched compact baseline and full result matrix

Measured on 2026-11-30 using Stu's prototype at `732c2171387105f567d66a27ccc573ddc2cbe2c8`. This is a local DataFusion physical-plan benchmark of one worker's partition layout; it does not run datafusion-distributed.

The required baseline is 16 compact inputs with the same rows and destinations as the full N-input plan. The original sweep changes active global partition IDs and key values as N increases; its range terminal also changes the output count. A direct comparison with its N = 16 row therefore does not hold those variables constant. This experiment does.

## Result

Keeping 1,600 input slots has residual cost even when all 1,584 empty slots are skipped. For the interleaved, cyclic-key workload, coalesce took **2.029 ms versus 1.103 ms with compact inputs (+83.9%)**. Hash(16) took **4.694 ms versus 3.626 ms (+29.5%)**. Both comparisons use skipping off for the compact baseline; the table below also includes compact inputs with skipping on.

Holding skipping **on for both layouts**, the remaining increases are **+54.1% for coalesce**, **+21.9% for Hash(16)**, and **+6.7% for Range(1,600)**. This comparison controls for the cost of enabling the skipping policy itself.

The missing **16 inputs → 1,600 outputs** baseline measured **50.529 ms**. The matched **1,600 inputs → 1,600 outputs, skipping on** case measured **51.889 ms** (+1.360 ms, +2.7%). The repeatability table reports each pass separately, because a small shuffle difference needs more care than the much larger coalesce and hash differences.

Skipping is nevertheless a large improvement over executing every advertised input: the full 1,600-output shuffle fell from **3,446.024 ms to 51.889 ms (66.4× faster)**. Validation confirmed 32 leaf `execute()` calls with skipping on, versus 3,200 with it off. Extra partition slots are not free, and skipping removes most of the cost of executing those slots.

## Full execution matrix

All timings are milliseconds. Each cell is the arithmetic mean of two Criterion pass means; each pass has 30 flat samples after warmup. No outliers were removed. The second pass reverses fixture and case order. Columns contain all four input-count/skipping combinations.

For each row, both representations use identical input rows, output partition count, and output split points. `Compact` has 16 input slots per join side. `Full` has N, of which N − 16 are empty. The N = 16 compact/full cases have identical layouts and serve as an unchanged control.

| Global N | Active placement | Key order | Terminal | Output partitions | Compact 16, skip off | Compact 16, skip on | Full N, skip off | Full N, skip on |
| -------: | ---------------- | --------- | -------- | ----------------: | -------------------: | ------------------: | ---------------: | --------------: |
|       16 | interleaved      | cyclic    | Coalesce |                 1 |                1.075 |               1.331 |            1.093 |           1.306 |
|       16 | interleaved      | cyclic    | Hash     |                16 |                3.973 |               4.176 |            3.860 |           4.085 |
|       16 | interleaved      | cyclic    | Range    |                16 |                2.703 |               2.927 |            2.654 |           2.877 |
|      160 | interleaved      | cyclic    | Coalesce |                 1 |                1.105 |               1.328 |            3.111 |           1.391 |
|      160 | interleaved      | cyclic    | Hash     |                16 |                3.883 |               4.185 |           12.221 |           4.233 |
|      160 | interleaved      | cyclic    | Range    |               160 |                7.158 |               7.340 |           39.041 |           7.446 |
|      800 | interleaved      | cyclic    | Coalesce |                 1 |                1.111 |               1.321 |           12.891 |           1.673 |
|      800 | interleaved      | cyclic    | Hash     |                16 |                3.818 |               4.138 |           57.538 |           4.492 |
|      800 | interleaved      | cyclic    | Range    |               800 |               26.037 |              26.038 |          821.670 |          26.582 |
|    1,600 | interleaved      | cyclic    | Coalesce |                 1 |                1.103 |               1.317 |           27.198 |           2.029 |
|    1,600 | interleaved      | cyclic    | Hash     |                16 |                3.626 |               3.850 |          127.047 |           4.694 |
|    1,600 | interleaved      | cyclic    | Range    |             1,600 |               50.529 |              48.647 |        3,446.024 |          51.889 |
|    1,600 | contiguous       | cyclic    | Coalesce |                 1 |                1.091 |               1.311 |           26.215 |           2.018 |
|    1,600 | contiguous       | cyclic    | Hash     |                16 |                3.579 |               3.802 |          127.699 |           4.610 |
|    1,600 | contiguous       | cyclic    | Range    |             1,600 |               50.658 |              50.686 |        3,468.582 |          51.751 |
|    1,600 | interleaved      | shuffled  | Coalesce |                 1 |                1.141 |               1.355 |           27.199 |           2.068 |
|    1,600 | interleaved      | shuffled  | Hash     |                16 |                3.321 |               3.588 |          126.286 |           4.394 |
|    1,600 | interleaved      | shuffled  | Range    |             1,600 |               50.935 |              51.941 |        3,438.964 |          52.119 |

The complete per-pass means, medians, 95% confidence intervals, and iteration counts are in [measurements.csv](benchmark-artifacts/empty-partitions-2026-11-30/measurements.csv). [matrix.csv](benchmark-artifacts/empty-partitions-2026-11-30/matrix.csv) includes both pass means and their range for every cell. A range across two passes is not a confidence interval.

## Remaining execution cost at 1,600 inputs

These are paired comparisons for the interleaved, cyclic-key fixture. The `compact skip on` rows hold the skipping policy constant and isolate the difference between the input layouts. The `compact skip off` rows compare the full skipped plan with the compact plan that does not need an emptiness check. Percentages use the compact case as the denominator.

| Terminal      | Compact baseline | Compact (ms) | Full, skip on (ms) | Difference (ms) | Difference (%) | Pass 1 difference (%) | Pass 2 difference (%) |
| ------------- | ---------------- | -----------: | -----------------: | --------------: | -------------: | --------------------: | --------------------: |
| Coalesce → 1  | skip off         |        1.103 |              2.029 |          +0.926 |          +83.9 |                 +88.2 |                 +79.6 |
| Coalesce → 1  | skip on          |        1.317 |              2.029 |          +0.712 |          +54.1 |                 +58.5 |                 +49.6 |
| Hash → 16     | skip off         |        3.626 |              4.694 |          +1.068 |          +29.5 |                 +32.0 |                 +26.9 |
| Hash → 16     | skip on          |        3.850 |              4.694 |          +0.844 |          +21.9 |                 +24.0 |                 +19.9 |
| Range → 1,600 | skip off         |       50.529 |             51.889 |          +1.360 |           +2.7 |                  +2.3 |                  +3.2 |
| Range → 1,600 | skip on          |       48.647 |             51.889 |          +3.242 |           +6.7 |                  +9.1 |                  +4.2 |

In the N = 16 control, identical compact/full cases differed by -2.8% to +1.7% across the combined means. This indicates the scale of run-to-run and order variation on this shared host; it is not a universal significance threshold. The few-percent shuffle difference is close to this control variation and needs confirmation on a representative distributed workload. The two-pass table and raw confidence intervals should accompany claims about small differences.

## Input-plan construction and statistics matrix

These measurements are separate from the execution matrix. `Build/drop` constructs and destroys the seven-node input tree using prebuilt Arrow batches; it excludes the terminal exchange. Each statistics sample uses a fresh `StatisticsContext` at the join root. `Loop` calls `compute(...Some(i))` once per input partition; `batch` calls `compute_partitions` once.

| Global N | Active placement | Key order | Input layout | Input slots | Build/drop (ms) | Stats loop (ms) | Stats batch (ms) |
| -------: | ---------------- | --------- | ------------ | ----------: | --------------: | --------------: | ---------------: |
|       16 | interleaved      | cyclic    | compact      |          16 |           0.061 |           0.228 |            0.188 |
|       16 | interleaved      | cyclic    | full         |          16 |           0.062 |           0.230 |            0.189 |
|      160 | interleaved      | cyclic    | compact      |          16 |           0.063 |           0.229 |            0.190 |
|      160 | interleaved      | cyclic    | full         |         160 |           0.128 |           0.873 |            0.217 |
|      800 | interleaved      | cyclic    | compact      |          16 |           0.063 |           0.228 |            0.190 |
|      800 | interleaved      | cyclic    | full         |         800 |           0.410 |           3.841 |            0.286 |
|    1,600 | interleaved      | cyclic    | compact      |          16 |           0.062 |           0.230 |            0.189 |
|    1,600 | interleaved      | cyclic    | full         |       1,600 |           0.739 |           8.227 |            0.370 |
|    1,600 | contiguous       | cyclic    | compact      |          16 |           0.062 |           0.228 |            0.190 |
|    1,600 | contiguous       | cyclic    | full         |       1,600 |           0.736 |           7.642 |            0.366 |
|    1,600 | interleaved      | shuffled  | compact      |          16 |           0.062 |           0.228 |            0.190 |
|    1,600 | interleaved      | shuffled  | full         |       1,600 |           0.742 |           7.923 |            0.370 |

For the primary 1,600-partition fixture, build/drop increased from 0.062 to 0.739 ms (+0.676 ms; 11.9×). Batched statistics increased from 0.189 to 0.370 ms (+0.181 ms). These measurements demonstrate costs outside leaf stream execution. They do not attribute the entire execution difference to a single function.

Execution with skipping already includes its statistics lookup. Do not add the standalone statistics timing again. Build/drop includes destruction of an unexecuted tree; execution includes destruction of the executed plan. Adding those two columns would not produce an exact end-to-end planning-plus-execution measurement.

## Plan and benchmark controls

```text
SlicedRangeSourceExec(I) -> FilterExec -> ProjectionExec --+
                                                         +-> HashJoinExec
SlicedRangeSourceExec(I) -> FilterExec -> ProjectionExec --+   (Inner, Partitioned)
                                                              |
                                                              v
                                     CoalescePartitionsExec -> 1
                                  or RepartitionExec -> Hash(16)
                                  or RepartitionExec -> Range(N)

I = 16 (compact) or N (full); active input partitions = 16 per side
```

Each active partition contains 4,096 `(a, b)` rows and 1,000 distinct join keys. With global partition ID p, `a = p * 10_000 + k % 1_000` and `b = k + 1`. The filter is `b > 0`; projection retains both columns. The inner join emits exactly 269,824 rows in every case. Interleaved active IDs are `i * (N / 16)` for i in 0..16. The contiguous control uses IDs 792..807. Shuffled cases permute the same row pairs with a fixed seed.

For each fixture, compact and full sources share the same prebuilt Arrow batches. Compact source cuts lie at the next active global partition's lower key; full source cuts are `p * 10_000`. Both range terminals use all N output partitions with cuts `p * 10_000 + 500`, and every output is drained, including empty outputs. Thus the large range comparison is 16 → 1,600 versus 1,600 → 1,600, with the same key values and destinations.

Every execution iteration builds a fresh plan before starting the timer. The timer covers `ExecutionPlan::execute`, draining all outputs with an eight-thread Tokio runtime, and final plan drop. Row-count and leaf-execution assertions run after timing. Data generation and plan construction are excluded. This follows the execution/teardown boundary of Stu's sweep.

The global prototype flag `ELIDE_EMPTY_INPUT_PARTITIONS` selects skipping off/on. Both settings use the same prototype implementation; skipping off is not a separate checkout of upstream main. Sources share one `Arc<Statistics>` for their empty partitions and distinct statistics for each active partition, as in the original benchmark. This enables pointer-identity memoization in `StatisticsContext::compute_elementwise_partitions`.

`RepartitionExecState::ensure_input_streams_initialized` still visits advertised inputs to identify the non-empty ones. It filters them before `consume_input_streams` creates exchange channels; the full 1,600-output case therefore uses 16 × 1,600 active input/output pairs instead of 1,600 × 1,600. `CoalescePartitionsExec::execute` similarly builds an active input list from batched statistics. See the [prototype repartition implementation](https://github.com/paradedb/datafusion/blob/732c2171387105f567d66a27ccc573ddc2cbe2c8/datafusion/physical-plan/src/repartition/mod.rs) and [statistics implementation](https://github.com/paradedb/datafusion/blob/732c2171387105f567d66a27ccc573ddc2cbe2c8/datafusion/physical-plan/src/statistics.rs).

## Correctness, environment, and reproducibility

The correctness preflight passed all 72 execution cases. It compares row counts and two order-independent row fingerprints in every output partition against compact/skipping-off results, checks batch statistics against individual-partition statistics, and verifies leaf execution counts. All cases emit 269,824 rows. Compact cases execute 32 leaves; full cases execute 2N with skipping off and 32 with it on. No empty leaf stream executes with skipping on.

The host has 16 Arm Neoverse-N1 CPUs and approximately 61 GiB RAM. The benchmark process was pinned to CPUs 8–15, with eight Tokio workers and no concurrent build or other benchmark started by this experiment. This was not an exclusively reserved host. Build: Rust 1.99.1, `release-nonlto`, optimization level 3, 16 codegen units, no LTO, locked dependencies, incremental compilation disabled.

Each pass has 108 cases: 72 execution cases and 36 build/statistics cases. Criterion 0.8.2 uses 30 flat samples, a 500 ms warmup, a requested 2 s measurement period, and 10,000 bootstrap resamples. Slow cases automatically run longer to collect all 30 samples. A short smoke pass is excluded from every result table. The second complete pass runs in a fresh process with reversed fixture and case order.

The [artifact README](benchmark-artifacts/empty-partitions-2026-11-30/README.md) gives reproduction commands. Included are the [harness patch](benchmark-artifacts/empty-partitions-2026-11-30/harness.patch), [runner](benchmark-artifacts/empty-partitions-2026-11-30/run.sh), [analysis script](benchmark-artifacts/empty-partitions-2026-11-30/analyze.py), [environment and hashes](benchmark-artifacts/empty-partitions-2026-11-30/environment.json), [validation records](benchmark-artifacts/empty-partitions-2026-11-30/validation.json), and [raw Criterion samples](benchmark-artifacts/empty-partitions-2026-11-30/criterion-raw.json.gz). The patch adds only a private test module; the prototype's production implementation is unchanged.

The published branch includes the lint fixes described in the artifact README.
The measured source snapshot is preserved in `harness.patch`, with its original
hash in `environment.json`.

## Original sweep reproduced on this host

The following is the unmodified `repartition::test::bench_empty_partition_sweep` output from the same optimized binary and CPU affinity. It uses Stu's median-of-five protocol, except three measurements for N = 1,600's range shuffle. Its timings should not be mixed with the Criterion means above. In particular, its N = 16 range row still has only 16 outputs.

| N (total) | Empty | Stats loop / batch (ms) | Coalesce N->1 no-elide / elide (ms) | Repart N->16 no-elide / elide (ms) | Repart N->N no-elide / elide (ms) | Leaf .execute() calls (no-elide -> elide) |
| --------: | ----: | ----------------------: | ----------------------------------: | ---------------------------------: | --------------------------------: | ----------------------------------------: |
|        16 |     0 |            0.22 / 0.185 |                         1.47 / 1.52 |                        5.43 / 5.46 |                       3.29 / 3.63 |                                  32 -> 32 |
|       160 |   144 |            0.75 / 0.213 |                         3.86 / 1.47 |                       13.69 / 5.33 |                      39.17 / 7.48 |                                 320 -> 32 |
|       800 |   784 |            3.15 / 0.290 |                        13.14 / 1.66 |                       61.64 / 5.37 |                    850.53 / 25.53 |                                1600 -> 32 |
|      1600 |  1584 |            6.09 / 0.374 |                        25.74 / 1.92 |                      122.25 / 4.52 |                   3484.41 / 53.45 |                                3200 -> 32 |

See the [original run log](benchmark-artifacts/empty-partitions-2026-11-30/logs/original-sweep.log) and [Stu's published benchmark](https://github.com/paradedb/datafusion/blob/732c2171387105f567d66a27ccc573ddc2cbe2c8/BENCHMARK_EMPTY_PARTITIONS.md). Differences from the published absolute timings reflect a different host and, for the main matrix, a different sampling protocol. The important comparison is between matched cases within this experiment.

## Scope of the conclusion

The compact source is an ordinary valid `Range(16)` count/layout baseline. It does not implement PR #26593's bounds API, nor demonstrate that compact and full layouts are semantically interchangeable for distributed scheduling. The contiguous control is closer to a single bounded worker slice; the interleaved fixture preserves Stu's original workload.

This experiment measures one local physical-plan shape with in-memory data, exact emptiness statistics, and shared empty-statistics objects. It does not measure optimizer passes, plan serialization, remote sources, RPCs, network shuffle, stage coordination, peak memory, or cluster throughput. It establishes that skipped extra slots can still cost time here; it does not by itself decide whether that cost justifies permanent bounds in `RangePartitioning`.
