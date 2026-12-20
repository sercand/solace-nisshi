// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Sercan Degirmenci
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reproduces idle `Fetch` polling amplification and long-poll wakeup latency.
//!
//! Run with SQLite (zero external dependencies):
//!   cargo run --release -p nisshi-broker --example idle_fetch_repro
//!
//! Or against PostgreSQL:
//!   NISSHI_REPRO_STORAGE_URL="postgres://postgres:postgres@localhost:5432/nisshi" \
//!     cargo run --release -p nisshi-broker --example idle_fetch_repro

use std::{
    collections::BTreeMap,
    env,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode, FetchRequest, IsolationLevel, NULL_TOPIC_ID, RequestInput,
    create_topics_request::CreatableTopic,
    fetch_request::{FetchPartition, FetchTopic},
    record::{Record, inflated},
};
use nisshi_storage::{
    BrokerRegistrationRequest, FetchService, FetchValidationLayer, Storage, StorageContainer,
    Topition,
};
use nisshi_storage_sql::{LiteEngineFactory, PostgresEngineFactory};
use opentelemetry::global;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use rama::{Layer as _, Service as _, extensions::Extensions};
use tempfile::TempDir;
use url::Url;
use uuid::Uuid;

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn process_cpu_seconds() -> Option<f64> {
    let pid = std::process::id().to_string();
    let output = Command::new("ps")
        .args(["-o", "cputime=", "-p", &pid])
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    // Formats: "MM:SS.cc" or "HH:MM:SS" or "D-HH:MM:SS"
    let parts: Vec<&str> = trimmed.split(':').collect();
    match parts.as_slice() {
        [m, s] => Some(m.parse::<f64>().ok()? * 60.0 + s.parse::<f64>().ok()?),
        [h, m, s] => Some(
            h.parse::<f64>().ok()? * 3600.0
                + m.parse::<f64>().ok()? * 60.0
                + s.parse::<f64>().ok()?,
        ),
        _ => None,
    }
}

fn snapshot_metrics(
    exporter: &InMemoryMetricExporter,
    provider: &SdkMeterProvider,
) -> (BTreeMap<String, u64>, BTreeMap<String, u64>, u64) {
    provider.force_flush().expect("flush metrics");
    let finished = exporter.get_finished_metrics().expect("get metrics");

    let mut ops = BTreeMap::new();
    let mut sql_by_query = BTreeMap::new();
    let mut total_sqlite_sql = 0u64;

    if let Some(rm) = finished.last() {
        for sm in rm.scope_metrics() {
            for metric in sm.metrics() {
                match (metric.name(), metric.data()) {
                    (
                        "nisshi_sqlite_engine_request_duration",
                        AggregatedMetrics::U64(MetricData::Histogram(hist)),
                    ) => {
                        for dp in hist.data_points() {
                            let op = dp
                                .attributes()
                                .find(|kv| kv.key.as_str() == "operation")
                                .map(|kv| kv.value.as_str().into_owned())
                                .unwrap_or_else(|| "unknown".into());
                            *ops.entry(op).or_default() += dp.count();
                        }
                    }
                    (
                        "nisshi_sqlite_duration",
                        AggregatedMetrics::U64(MetricData::Histogram(hist)),
                    ) => {
                        for dp in hist.data_points() {
                            total_sqlite_sql += dp.count();
                        }
                    }
                    (
                        "nisshi_sqlite_requests" | "nisshi_sql_requests",
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) => {
                        for dp in sum.data_points() {
                            let name = dp
                                .attributes()
                                .find(|kv| kv.key.as_str() == "sql" || kv.key.as_str() == "query")
                                .map(|kv| kv.value.as_str().into_owned())
                                .unwrap_or_else(|| "all".into());
                            *sql_by_query.entry(name).or_default() += dp.value();
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    (ops, sql_by_query, total_sqlite_sql)
}

fn diff_map(
    after: &BTreeMap<String, u64>,
    before: &BTreeMap<String, u64>,
) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for (k, v) in after {
        let prev = before.get(k).copied().unwrap_or(0);
        if *v > prev {
            _ = out.insert(k.clone(), v - prev);
        }
    }
    out
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let topics_count = env_usize("TOPICS", 20);
    let partitions_per_topic = env_usize("PARTITIONS", 3);
    let max_wait_ms = i32::try_from(env_u64("MAX_WAIT_MS", 5_000))?;
    let idle_secs = env_u64("DURATION_SECS", 10);
    let latency_samples = env_usize("LATENCY_SAMPLES", 5);

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();
    global::set_meter_provider(provider.clone());

    let _tmp_dir: Option<TempDir>;
    let storage_url = match env::var("NISSHI_REPRO_STORAGE_URL") {
        Ok(url) if !url.is_empty() => {
            _tmp_dir = None;
            Url::parse(&url)?
        }
        _ => {
            let dir = TempDir::new()?;
            let db_path = dir.path().join("nisshi-repro.db");
            let url = Url::parse(&format!("sqlite:///{}", db_path.display()))?;
            _tmp_dir = Some(dir);
            url
        }
    };

    let cluster_id = format!("repro-{}", Uuid::new_v4());
    let mut builder = StorageContainer::builder()
        .cluster_id(cluster_id.clone())
        .node_id(111)
        .advertised_listener(Url::parse("tcp://127.0.0.1:9092")?)
        .storage(storage_url.clone())
        .silent(true);
    builder.with_factory(Arc::new(LiteEngineFactory));
    builder.with_factory(Arc::new(PostgresEngineFactory));
    let storage = builder.build().await?;

    storage
        .register_broker(BrokerRegistrationRequest {
            broker_id: 111,
            cluster_id: cluster_id.clone(),
            incarnation_id: Uuid::new_v4(),
            rack: None,
        })
        .await?;

    let mut topic_names = Vec::with_capacity(topics_count);
    for i in 0..topics_count {
        let name = format!("repro-topic-{i:02}");
        _ = storage
            .create_topic(
                CreatableTopic::default()
                    .name(name.clone())
                    .num_partitions(i32::try_from(partitions_per_topic)?)
                    .replication_factor(1)
                    .assignments(Some(vec![]))
                    .configs(Some(vec![])),
                false,
            )
            .await?;
        topic_names.push(name);
    }

    println!("=== Nisshi Idle Fetch Repro ===");
    println!(
        "storage={} topics={} partitions_per_topic={} total_partitions={} max_wait_ms={} idle_secs={}",
        storage_url.scheme(),
        topics_count,
        partitions_per_topic,
        topics_count * partitions_per_topic,
        max_wait_ms,
        idle_secs
    );

    // Phase 1: Idle long-poll load
    let (ops_before, pg_before, sqlite_sql_before) = snapshot_metrics(&exporter, &provider);
    let cpu_before = process_cpu_seconds();
    let started = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let completed_fetches = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(topics_count);
    for topic in &topic_names {
        let storage = storage.clone();
        let topic = topic.clone();
        let stop = Arc::clone(&stop);
        let completed_fetches = Arc::clone(&completed_fetches);
        handles.push(tokio::spawn(async move {
            let service = FetchValidationLayer::new()
                .layer(FetchService { storage })
                .boxed();
            let partitions: Vec<FetchPartition> = (0..partitions_per_topic)
                .map(|p| {
                    FetchPartition::default()
                        .partition(i32::try_from(p).expect("partition index"))
                        .fetch_offset(0)
                        .partition_max_bytes(1_048_576)
                })
                .collect();

            while !stop.load(Ordering::Relaxed) {
                let req = RequestInput {
                    request: FetchRequest::default()
                        .max_wait_ms(max_wait_ms)
                        .min_bytes(1)
                        .max_bytes(Some(52_428_800))
                        .isolation_level(Some((&IsolationLevel::ReadUncommitted).into()))
                        .topics(Some(vec![
                            FetchTopic::default()
                                .topic(Some(topic.clone()))
                                .topic_id(Some(NULL_TOPIC_ID))
                                .partitions(Some(partitions.clone())),
                        ])),
                    extensions: Extensions::default(),
                };
                let resp = service.serve(req).await.expect("fetch serve");
                assert_eq!(
                    resp.error_code,
                    Some(i16::from(ErrorCode::None)),
                    "unexpected fetch error"
                );
                _ = completed_fetches.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    tokio::time::sleep(Duration::from_secs(idle_secs)).await;
    stop.store(true, Ordering::Relaxed);
    // Snapshot immediately at the end of the idle window (before trailing waits finish).
    let elapsed_secs = started.elapsed().as_secs_f64();
    let cpu_after = process_cpu_seconds();
    let (ops_after, pg_after, sqlite_sql_after) = snapshot_metrics(&exporter, &provider);

    for h in handles {
        h.abort();
    }

    let ops_delta = diff_map(&ops_after, &ops_before);
    let pg_delta = diff_map(&pg_after, &pg_before);
    let sqlite_sql_delta = sqlite_sql_after.saturating_sub(sqlite_sql_before);

    println!("\n--- Phase 1: Idle Load ({elapsed_secs:.2}s) ---");
    println!(
        "completed_fetch_rpcs={}",
        completed_fetches.load(Ordering::Relaxed)
    );
    if let (Some(c0), Some(c1)) = (cpu_before, cpu_after) {
        let cpu_s = (c1 - c0).max(0.0);
        println!(
            "process_cpu_time={cpu_s:.2}s ({:.1}% of 1 core)",
            (cpu_s / elapsed_secs) * 100.0
        );
    }
    if !ops_delta.is_empty() {
        println!("sqlite_engine_ops:");
        for (op, count) in &ops_delta {
            println!(
                "  {op:<20} {count:>8} ({:.1}/s)",
                *count as f64 / elapsed_secs
            );
        }
        println!(
            "  {:<20} {:>8} ({:.1}/s)",
            "TOTAL_SQL_QUERIES",
            sqlite_sql_delta,
            sqlite_sql_delta as f64 / elapsed_secs
        );
    }
    if !pg_delta.is_empty() {
        let total_sql: u64 = pg_delta.values().sum();
        println!("sql_requests:");
        for (q, count) in &pg_delta {
            println!(
                "  {q:<32} {count:>8} ({:.1}/s)",
                *count as f64 / elapsed_secs
            );
        }
        println!(
            "  {:<32} {:>8} ({:.1}/s)",
            "TOTAL_SQL_REQUESTS",
            total_sql,
            total_sql as f64 / elapsed_secs
        );
    }

    // Phase 2: Produce-to-consume wakeup latency while a Fetch is parked in max_wait
    let latency_topic = "repro-latency-topic".to_owned();
    _ = storage
        .create_topic(
            CreatableTopic::default()
                .name(latency_topic.clone())
                .num_partitions(1)
                .replication_factor(1)
                .assignments(Some(vec![]))
                .configs(Some(vec![])),
            false,
        )
        .await?;
    let tp = Topition::new(latency_topic.clone(), 0);

    let mut latencies_ms = Vec::with_capacity(latency_samples);
    for sample in 0..latency_samples {
        let fetch_storage = storage.clone();
        let topic = latency_topic.clone();
        let fetch_offset = i64::try_from(sample)?;
        let fetch_task = tokio::spawn(async move {
            let service = FetchValidationLayer::new()
                .layer(FetchService {
                    storage: fetch_storage,
                })
                .boxed();
            let req = RequestInput {
                request: FetchRequest::default()
                    .max_wait_ms(max_wait_ms)
                    .min_bytes(1)
                    .max_bytes(Some(52_428_800))
                    .isolation_level(Some((&IsolationLevel::ReadUncommitted).into()))
                    .topics(Some(vec![
                        FetchTopic::default()
                            .topic(Some(topic))
                            .topic_id(Some(NULL_TOPIC_ID))
                            .partitions(Some(vec![
                                FetchPartition::default()
                                    .partition(0)
                                    .fetch_offset(fetch_offset)
                                    .partition_max_bytes(1_048_576),
                            ])),
                    ])),
                extensions: Extensions::default(),
            };
            let resp = service.serve(req).await.expect("latency fetch");
            let delivered_at = Instant::now();
            let has_records = resp
                .responses
                .as_deref()
                .unwrap_or_default()
                .iter()
                .flat_map(|t| t.partitions.as_deref().unwrap_or_default())
                .any(|p| p.records.is_some());
            assert!(has_records, "fetch returned without the produced record");
            delivered_at
        });

        // Let the Fetch finish its initial empty round and park inside max_wait.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let batch = inflated::Batch::builder()
            .record(Record::builder().value(Some(Bytes::from_static(b"ping"))))
            .build()
            .and_then(TryInto::try_into)?;
        let produced_at = Instant::now();
        _ = storage.produce(None, &tp, batch).await?;

        let delivered_at = fetch_task.await?;
        latencies_ms.push(
            delivered_at
                .saturating_duration_since(produced_at)
                .as_secs_f64()
                * 1000.0,
        );
    }

    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let p50 = latencies_ms[latencies_ms.len() / 2];
    let max = *latencies_ms.last().unwrap_or(&0.0);
    let min = *latencies_ms.first().unwrap_or(&0.0);

    println!(
        "\n--- Phase 2: Produce-to-Consume Latency ({latency_samples} samples, max_wait_ms={max_wait_ms}) ---"
    );
    println!("min={min:.1}ms  p50={p50:.1}ms  max={max:.1}ms");

    Ok(())
}
