// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Duration;

use arrow::array::Int64Array;
use arrow::datatypes::Field;
use criterion::{BenchmarkId, Criterion, SamplingMode};
use datafusion_common::NullEquality;
use datafusion_common::instant::Instant;
use datafusion_expr::{JoinType, Operator};
use datafusion_physical_expr::expressions::{BinaryExpr, col, lit};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;

use crate::coalesce_partitions::CoalescePartitionsExec;
use crate::execution_plan::{Boundedness, EmissionType};
use crate::filter::FilterExec;
use crate::joins::{HashJoinExec, PartitionMode};
use crate::memory::MemoryStream;

const ACTIVE: usize = 16;
const ROWS: usize = 4096;
const DISTINCT: usize = 1000;
const EXPECTED_ROWS: usize = ACTIVE * (96 * 25 + 904 * 16);

#[derive(Clone, Copy, Debug)]
enum Shape {
    Compact,
    Full,
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Full => "full",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Terminal {
    Coalesce,
    Hash16,
    RangeN,
}

impl Terminal {
    fn name(self) -> &'static str {
        match self {
            Self::Coalesce => "coalesce",
            Self::Hash16 => "hash16",
            Self::RangeN => "range_n",
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct FixtureSpec {
    n: usize,
    contiguous: bool,
    shuffled: bool,
}

impl FixtureSpec {
    fn name(self) -> String {
        format!(
            "n{:04}_{}_{}",
            self.n,
            if self.contiguous {
                "contiguous"
            } else {
                "interleaved"
            },
            if self.shuffled { "shuffled" } else { "cyclic" },
        )
    }
}

fn fixture_specs() -> Vec<FixtureSpec> {
    let mut specs = [16, 160, 800, 1600]
        .into_iter()
        .map(|n| FixtureSpec {
            n,
            contiguous: false,
            shuffled: false,
        })
        .collect::<Vec<_>>();
    specs.push(FixtureSpec {
        n: 1600,
        contiguous: true,
        shuffled: false,
    });
    specs.push(FixtureSpec {
        n: 1600,
        contiguous: false,
        shuffled: true,
    });
    specs
}

#[derive(Debug)]
struct SlicedRangeSourceExec {
    schema: SchemaRef,
    partitions: Vec<Vec<RecordBatch>>,
    partition_stats: Vec<Arc<Statistics>>,
    overall_stats: Arc<Statistics>,
    cache: Arc<PlanProperties>,
    executed: Arc<AtomicUsize>,
}

impl DisplayAs for SlicedRangeSourceExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SlicedRangeSourceExec")
    }
}

impl ExecutionPlan for SlicedRangeSourceExec {
    fn name(&self) -> &'static str {
        "SlicedRangeSourceExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.executed.fetch_add(1, AtomicOrdering::Relaxed);
        Ok(Box::pin(MemoryStream::try_new(
            self.partitions[partition].clone(),
            Arc::clone(&self.schema),
            None,
        )?))
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(match args.partition() {
            Some(index) => Arc::clone(&self.partition_stats[index]),
            None => Arc::clone(&self.overall_stats),
        })
    }
}

struct Fixture {
    spec: FixtureSpec,
    schema: SchemaRef,
    global_ids: Vec<usize>,
    batches: Vec<RecordBatch>,
}

impl Fixture {
    fn new(spec: FixtureSpec) -> Result<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let global_ids = (0..ACTIVE)
            .map(|i| {
                if spec.contiguous {
                    (spec.n - ACTIVE) / 2 + i
                } else {
                    i * (spec.n / ACTIVE)
                }
            })
            .collect::<Vec<_>>();
        let mut batches = Vec::new();
        for &global_id in &global_ids {
            let base = (global_id * 10_000) as i64;
            let mut values = (0..ROWS)
                .map(|k| (base + (k % DISTINCT) as i64, (k + 1) as i64))
                .collect::<Vec<_>>();
            if spec.shuffled {
                values.shuffle(&mut StdRng::seed_from_u64(
                    0xe11de016_u64 ^ global_id as u64,
                ));
            }
            batches.push(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(
                        values.iter().map(|(a, _)| *a).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        values.iter().map(|(_, b)| *b).collect::<Vec<_>>(),
                    )),
                ],
            )?);
        }
        Ok(Self {
            spec,
            schema,
            global_ids,
            batches,
        })
    }

    fn input_count(&self, shape: Shape) -> usize {
        match shape {
            Shape::Compact => ACTIVE,
            Shape::Full => self.spec.n,
        }
    }

    fn build_input(
        &self,
        shape: Shape,
    ) -> Result<(Arc<dyn ExecutionPlan>, Arc<AtomicUsize>)> {
        let executed = Arc::new(AtomicUsize::new(0));
        let build_side = || -> Result<Arc<dyn ExecutionPlan>> {
            let input_count = self.input_count(shape);
            let empty_stats = Arc::new(
                Statistics::new_unknown(&self.schema)
                    .with_num_rows(Precision::Exact(0))
                    .with_total_byte_size(Precision::Exact(0)),
            );
            let mut partitions = vec![vec![]; input_count];
            let mut partition_stats = vec![Arc::clone(&empty_stats); input_count];
            for (local, &global) in self.global_ids.iter().enumerate() {
                let index = match shape {
                    Shape::Compact => local,
                    Shape::Full => global,
                };
                partitions[index] = vec![self.batches[local].clone()];
                let base = (global * 10_000) as i64;
                partition_stats[index] = Arc::new(Statistics {
                    num_rows: Precision::Exact(ROWS),
                    total_byte_size: Precision::Exact(ROWS * 16),
                    column_statistics: vec![
                        ColumnStatistics {
                            null_count: Precision::Exact(0),
                            min_value: Precision::Exact(ScalarValue::Int64(Some(base))),
                            max_value: Precision::Exact(ScalarValue::Int64(Some(
                                base + 999,
                            ))),
                            distinct_count: Precision::Exact(DISTINCT),
                            ..ColumnStatistics::new_unknown()
                        },
                        ColumnStatistics {
                            null_count: Precision::Exact(0),
                            min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
                            max_value: Precision::Exact(ScalarValue::Int64(Some(
                                ROWS as i64,
                            ))),
                            distinct_count: Precision::Exact(ROWS),
                            ..ColumnStatistics::new_unknown()
                        },
                    ],
                });
            }
            let cuts = match shape {
                Shape::Compact => {
                    self.global_ids.iter().copied().skip(1).collect::<Vec<_>>()
                }
                Shape::Full => (1..self.spec.n).collect::<Vec<_>>(),
            };
            let split_points = cuts
                .into_iter()
                .map(|p| {
                    SplitPoint::new(vec![ScalarValue::Int64(Some((p * 10_000) as i64))])
                })
                .collect();
            let ordering: LexOrdering = [PhysicalSortExpr::new(
                col("a", &self.schema)?,
                SortOptions::default(),
            )]
            .into();
            let leaf: Arc<dyn ExecutionPlan> = Arc::new(SlicedRangeSourceExec {
                schema: Arc::clone(&self.schema),
                partitions,
                partition_stats,
                overall_stats: Arc::new(
                    Statistics::new_unknown(&self.schema)
                        .with_num_rows(Precision::Exact(ACTIVE * ROWS)),
                ),
                cache: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(Arc::clone(&self.schema)),
                    Partitioning::Range(RangePartitioning::try_new(
                        ordering,
                        split_points,
                    )?),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
                executed: Arc::clone(&executed),
            });
            let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                col("b", &self.schema)?,
                Operator::Gt,
                lit(0_i64),
            ));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, leaf)?);
            Ok(Arc::new(ProjectionExec::try_new(
                vec![
                    (col("a", &self.schema)?, "a".into()),
                    (col("b", &self.schema)?, "b".into()),
                ],
                filter,
            )?))
        };
        let join = Arc::new(HashJoinExec::try_new(
            build_side()?,
            build_side()?,
            vec![(col("a", &self.schema)?, col("a", &self.schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        Ok((join, executed))
    }

    fn terminal(
        &self,
        input: Arc<dyn ExecutionPlan>,
        terminal: Terminal,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        Ok(match terminal {
            Terminal::Coalesce => Arc::new(CoalescePartitionsExec::new(input)),
            Terminal::Hash16 => Arc::new(RepartitionExec::try_new(
                input,
                Partitioning::Hash(vec![col("a", &schema)?], ACTIVE),
            )?),
            Terminal::RangeN => {
                let splits = (1..self.spec.n)
                    .map(|p| {
                        SplitPoint::new(vec![ScalarValue::Int64(Some(
                            (p * 10_000 + 500) as i64,
                        ))])
                    })
                    .collect();
                let ordering: LexOrdering = [PhysicalSortExpr::new(
                    col("a", &schema)?,
                    SortOptions::default(),
                )]
                .into();
                Arc::new(RepartitionExec::try_new(
                    input,
                    Partitioning::Range(RangePartitioning::try_new(ordering, splits)?),
                )?)
            }
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Digest {
    rows: usize,
    sum: u64,
    squares: u64,
}

async fn drain(
    plan: Arc<dyn ExecutionPlan>,
    task_ctx: &Arc<TaskContext>,
    check_values: bool,
) -> Result<Vec<Digest>> {
    let output_count = plan.output_partitioning().partition_count();
    let mut tasks = tokio::task::JoinSet::new();
    for partition in 0..output_count {
        let mut stream = plan.execute(partition, Arc::clone(task_ctx))?;
        tasks.spawn(async move {
            let mut digest = Digest::default();
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                digest.rows += batch.num_rows();
                if check_values {
                    let arrays = batch
                        .columns()
                        .iter()
                        .map(|array| array.as_any().downcast_ref::<Int64Array>().unwrap())
                        .collect::<Vec<_>>();
                    for row in 0..batch.num_rows() {
                        let mut hash = 0xcbf29ce484222325_u64;
                        for array in &arrays {
                            hash ^= array.value(row) as u64;
                            hash = hash.wrapping_mul(0x100000001b3);
                            hash ^= hash >> 29;
                        }
                        digest.sum = digest.sum.wrapping_add(hash);
                        digest.squares =
                            digest.squares.wrapping_add(hash.wrapping_mul(hash));
                    }
                }
            }
            Ok::<_, DataFusionError>((partition, digest))
        });
    }
    let mut result = vec![Digest::default(); output_count];
    while let Some(result_item) = tasks.join_next().await {
        let (partition, digest) = result_item.unwrap()?;
        result[partition] = digest;
    }
    Ok(result)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap()
}

struct ResetSkipping;

impl Drop for ResetSkipping {
    fn drop(&mut self) {
        ELIDE_EMPTY_INPUT_PARTITIONS.store(false, AtomicOrdering::SeqCst);
    }
}

#[test]
#[ignore = "standalone experiment validation"]
fn empty_partition_baseline_validation() -> Result<()> {
    let _reset = ResetSkipping;
    let runtime = runtime();
    let task_ctx = Arc::new(TaskContext::default());
    let mut records = Vec::new();
    for spec in fixture_specs() {
        let fixture = Fixture::new(spec)?;
        for shape in [Shape::Compact, Shape::Full] {
            let (plan, _) = fixture.build_input(shape)?;
            let batch = StatisticsContext::new().compute_partitions(plan.as_ref())?;
            let individual_ctx = StatisticsContext::new();
            let mut empty = 0;
            for (partition, stats) in batch.iter().enumerate() {
                let individual = individual_ctx.compute(
                    plan.as_ref(),
                    &StatisticsArgs::new().with_partition(Some(partition)),
                )?;
                assert_eq!(
                    stats.as_ref(),
                    individual.as_ref(),
                    "{} {} p{partition}",
                    spec.name(),
                    shape.name()
                );
                empty += usize::from(stats.num_rows == Precision::Exact(0));
            }
            assert_eq!(batch.len(), fixture.input_count(shape));
            assert_eq!(empty, fixture.input_count(shape) - ACTIVE);
        }
        for terminal in [Terminal::Coalesce, Terminal::Hash16, Terminal::RangeN] {
            let mut reference = None;
            for shape in [Shape::Compact, Shape::Full] {
                for skip in [false, true] {
                    ELIDE_EMPTY_INPUT_PARTITIONS.store(skip, AtomicOrdering::SeqCst);
                    let (input, executed) = fixture.build_input(shape)?;
                    let plan = fixture.terminal(input, terminal)?;
                    let output = runtime.block_on(drain(plan, &task_ctx, true))?;
                    let total_rows: usize = output.iter().map(|digest| digest.rows).sum();
                    assert_eq!(total_rows, EXPECTED_ROWS);
                    let expected_leaves = 2 * if skip {
                        ACTIVE
                    } else {
                        fixture.input_count(shape)
                    };
                    assert_eq!(executed.load(AtomicOrdering::Relaxed), expected_leaves);
                    if let Some(expected) = &reference {
                        assert_eq!(
                            &output,
                            expected,
                            "{} {} {} skip={skip}",
                            spec.name(),
                            shape.name(),
                            terminal.name()
                        );
                    } else {
                        reference = Some(output.clone());
                    }
                    let fingerprint = output.iter().enumerate().fold(
                        0_u64,
                        |hash, (partition, digest)| {
                            hash.rotate_left(7)
                                ^ digest.sum
                                ^ digest.squares.rotate_left(13)
                                ^ digest.rows as u64
                                ^ partition as u64
                        },
                    );
                    records.push(serde_json::json!({
                        "fixture": spec.name(), "global_partitions": spec.n,
                        "shape": shape.name(), "input_partitions": fixture.input_count(shape),
                        "skipping": skip, "terminal": terminal.name(),
                        "output_partitions": output.len(), "output_rows": total_rows,
                        "leaf_execute_calls": expected_leaves,
                        "output_partition_fingerprint": format!("{fingerprint:016x}"),
                        "matches_compact_baseline": true,
                    }));
                }
            }
        }
        println!(
            "validated {}: identical output rows, buckets and fingerprints; correct empty statistics and leaf counts",
            spec.name()
        );
    }
    if let Ok(path) = std::env::var("EMPTY_PARTITION_VALIDATION_JSON") {
        std::fs::write(path, serde_json::to_string_pretty(&records).unwrap()).unwrap();
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum BenchmarkTask {
    Build(Shape),
    Stats(Shape, bool),
    Execute(Shape, bool, Terminal),
}

impl BenchmarkTask {
    fn metric(self) -> &'static str {
        match self {
            Self::Build(_) => "plan_build_drop",
            Self::Stats(_, false) => "stats_loop",
            Self::Stats(_, true) => "stats_batch",
            Self::Execute(_, _, Terminal::Coalesce) => "execute_coalesce",
            Self::Execute(_, _, Terminal::Hash16) => "execute_hash16",
            Self::Execute(_, _, Terminal::RangeN) => "execute_range_n",
        }
    }

    fn shape(self) -> Shape {
        match self {
            Self::Build(shape) | Self::Stats(shape, _) | Self::Execute(shape, _, _) => {
                shape
            }
        }
    }

    fn case_name(self, spec: FixtureSpec) -> String {
        let suffix = match self {
            Self::Execute(_, true, _) => "on",
            Self::Execute(_, false, _) => "off",
            _ => "na",
        };
        format!("{}_{}_{}", spec.name(), self.shape().name(), suffix)
    }
}

fn benchmark_tasks() -> Vec<BenchmarkTask> {
    let mut tasks = Vec::new();
    for shape in [Shape::Compact, Shape::Full] {
        tasks.push(BenchmarkTask::Build(shape));
        tasks.push(BenchmarkTask::Stats(shape, false));
        tasks.push(BenchmarkTask::Stats(shape, true));
    }
    for terminal in [Terminal::Coalesce, Terminal::Hash16, Terminal::RangeN] {
        for (shape, skipping) in [
            (Shape::Compact, false),
            (Shape::Full, true),
            (Shape::Full, false),
            (Shape::Compact, true),
        ] {
            tasks.push(BenchmarkTask::Execute(shape, skipping, terminal));
        }
    }
    tasks
}

#[test]
#[ignore = "standalone Criterion experiment; run with one test thread"]
fn empty_partition_baseline_criterion() -> Result<()> {
    let _reset = ResetSkipping;
    let runtime = runtime();
    let task_ctx = Arc::new(TaskContext::default());
    let output = PathBuf::from(
        std::env::var("EMPTY_PARTITION_CRITERION_DIR")
            .expect("set EMPTY_PARTITION_CRITERION_DIR"),
    );
    let round: usize = std::env::var("EMPTY_PARTITION_ROUND")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .unwrap();
    let samples: usize = std::env::var("EMPTY_PARTITION_SAMPLES")
        .unwrap_or_else(|_| "30".into())
        .parse()
        .unwrap();
    let measurement_ms: u64 = std::env::var("EMPTY_PARTITION_MEASUREMENT_MS")
        .unwrap_or_else(|_| "2000".into())
        .parse()
        .unwrap();
    let warmup_ms: u64 = std::env::var("EMPTY_PARTITION_WARMUP_MS")
        .unwrap_or_else(|_| "500".into())
        .parse()
        .unwrap();
    let filter = std::env::var("EMPTY_PARTITION_FILTER").unwrap_or_default();
    let mut criterion = Criterion::default()
        .sample_size(samples)
        .warm_up_time(Duration::from_millis(warmup_ms))
        .measurement_time(Duration::from_millis(measurement_ms))
        .nresamples(10_000)
        .without_plots()
        .output_directory(&output);
    let mut specs = fixture_specs();
    let mut tasks = benchmark_tasks();
    if round.is_multiple_of(2) {
        specs.reverse();
        tasks.reverse();
    }
    let mut group = criterion.benchmark_group("empty_partition_baseline");
    group.sampling_mode(SamplingMode::Flat);
    for spec in specs {
        let fixture = Fixture::new(spec)?;
        for &task in &tasks {
            let case_name = task.case_name(spec);
            let full_name = format!("{}/{case_name}", task.metric());
            if !full_name.contains(&filter) {
                continue;
            }
            println!("BENCH_CASE round={round} {full_name}");
            let id = BenchmarkId::new(task.metric(), &case_name);
            match task {
                BenchmarkTask::Build(shape) => {
                    group.bench_function(id, |b| {
                        b.iter(|| black_box(fixture.build_input(shape).unwrap()));
                    });
                }
                BenchmarkTask::Stats(shape, batch) => {
                    let (plan, _) = fixture.build_input(shape)?;
                    group.bench_function(id, |b| {
                        b.iter(|| {
                            let context = StatisticsContext::new();
                            let count = if batch {
                                context
                                    .compute_partitions(plan.as_ref())
                                    .unwrap()
                                    .iter()
                                    .filter(|s| s.num_rows == Precision::Exact(0))
                                    .count()
                            } else {
                                (0..fixture.input_count(shape))
                                    .filter(|&partition| {
                                        context
                                            .compute(
                                                plan.as_ref(),
                                                &StatisticsArgs::new()
                                                    .with_partition(Some(partition)),
                                            )
                                            .unwrap()
                                            .num_rows
                                            == Precision::Exact(0)
                                    })
                                    .count()
                            };
                            black_box(count)
                        });
                    });
                }
                BenchmarkTask::Execute(shape, skipping, terminal) => {
                    ELIDE_EMPTY_INPUT_PARTITIONS.store(skipping, AtomicOrdering::SeqCst);
                    group.bench_function(id, |b| {
                        b.iter_custom(|iterations| {
                            runtime.block_on(async {
                                let mut measured = Duration::ZERO;
                                for _ in 0..iterations {
                                    let (input, executed) =
                                        fixture.build_input(shape).unwrap();
                                    let plan = fixture.terminal(input, terminal).unwrap();
                                    let started = Instant::now();
                                    let output =
                                        drain(plan, &task_ctx, false).await.unwrap();
                                    measured += started.elapsed();
                                    let rows: usize =
                                        output.iter().map(|digest| digest.rows).sum();
                                    assert_eq!(rows, EXPECTED_ROWS);
                                    assert_eq!(
                                        executed.load(AtomicOrdering::Relaxed),
                                        2 * if skipping {
                                            ACTIVE
                                        } else {
                                            fixture.input_count(shape)
                                        },
                                    );
                                    black_box(rows);
                                }
                                measured
                            })
                        });
                    });
                }
            }
        }
    }
    group.finish();
    criterion.final_summary();
    Ok(())
}
