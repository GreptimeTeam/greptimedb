// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Per-job timing and written bytes for the `COPY DATABASE ... TO` logs.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use datatypes::schema::SchemaRef;
use futures::Stream;
use tokio::time::Instant;

/// Number of slowest jobs named in the request summary.
const SLOWEST_JOBS: usize = 5;

/// What one table or Metric physical-group export observed.
pub(crate) struct ExportJobStats {
    /// The table name, or `<physical> (<n> logical tables)` for a Metric group.
    pub(crate) name: String,
    /// Rows written by the job.
    pub(crate) rows: usize,
    /// Bytes the job's writers accepted for its output files or pack streams.
    pub(crate) bytes: u64,
    /// From the job start to its writer closing.
    pub(crate) elapsed: Duration,
    /// From the job start to the first non-empty batch.
    pub(crate) first_batch: Option<Duration>,
    /// Time spent opening the query plus time the writer waited on the scan stream.
    pub(crate) scan_wait: Duration,
}

impl ExportJobStats {
    /// Time not spent waiting on the scan.
    pub(crate) fn write_time(&self) -> Duration {
        self.elapsed.saturating_sub(self.scan_wait)
    }
}

impl fmt::Display for ExportJobStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: rows={}, bytes={}, elapsed={:.3?}, throughput={}/s, first_batch=",
            self.name,
            self.rows,
            ReadableSize(self.bytes),
            self.elapsed,
            throughput(self.bytes, self.elapsed)
        )?;
        match self.first_batch {
            Some(first_batch) => write!(f, "{first_batch:.3?}")?,
            None => write!(f, "none")?,
        }
        write!(
            f,
            ", scan_wait={:.3?}, write={:.3?}",
            self.scan_wait,
            self.write_time()
        )
    }
}

/// Times one export job from its start until its writer closes.
pub(crate) struct ExportJobTimer {
    scan: Arc<ScanTiming>,
    written: Arc<AtomicU64>,
}

struct ScanTiming {
    started: Instant,
    wait_nanos: AtomicU64,
    first_batch: OnceLock<Duration>,
}

impl ScanTiming {
    fn add_wait(&self, wait: Duration) {
        let nanos = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self.wait_nanos.fetch_add(nanos, Ordering::Relaxed);
    }
}

impl ExportJobTimer {
    /// Starts timing a job.
    pub(crate) fn start() -> Self {
        Self {
            scan: Arc::new(ScanTiming {
                started: Instant::now(),
                wait_nanos: AtomicU64::new(0),
                first_batch: OnceLock::new(),
            }),
            written: Arc::default(),
        }
    }

    /// The counter the job's writers add their written bytes to.
    pub(crate) fn written_bytes(&self) -> &Arc<AtomicU64> {
        &self.written
    }

    /// Awaits the query that opens the scan and counts its time as scan wait.
    pub(crate) async fn scan<T>(&self, open: impl Future<Output = T>) -> T {
        let started = Instant::now();
        let output = open.await;
        self.scan.add_wait(started.elapsed());
        output
    }

    /// Wraps the scan stream so the time its consumer waits for each batch counts as scan wait.
    pub(crate) fn wrap(&self, stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        Box::pin(TimedStream {
            inner: stream,
            scan: self.scan.clone(),
            waiting_since: None,
        })
    }

    /// Returns the job's stats as of now.
    pub(crate) fn finish(&self, name: String, rows: usize) -> ExportJobStats {
        ExportJobStats {
            name,
            rows,
            bytes: self.written.load(Ordering::Relaxed),
            elapsed: self.scan.started.elapsed(),
            first_batch: self.scan.first_batch.get().copied(),
            scan_wait: Duration::from_nanos(self.scan.wait_nanos.load(Ordering::Relaxed)),
        }
    }
}

/// Returns a warning when an explicit `parallelism` option exceeds the number of jobs.
pub(crate) fn idle_parallelism_warning(
    location: &str,
    options: &HashMap<String, String>,
    parallelism: usize,
    jobs: usize,
) -> Option<String> {
    (options.contains_key("parallelism") && parallelism > jobs).then(|| {
        format!(
            "Export to {location}: parallelism={parallelism} exceeds jobs={jobs}, so {} job slots stay idle",
            parallelism - jobs
        )
    })
}

/// Formats the one-line summary of an export request. `sum_*` values add up
/// every job, so they can exceed `wall` when jobs run concurrently. `wall`
/// includes `pack_finish`; worker usage covers only `jobs_wall`, the time before it.
pub(crate) fn format_export_summary(
    location: &str,
    jobs: &[ExportJobStats],
    parallelism: usize,
    wall: Duration,
    pack_finish: Option<Duration>,
) -> String {
    let rows = jobs.iter().map(|job| job.rows).sum::<usize>();
    let bytes = jobs.iter().map(|job| job.bytes).sum::<u64>();
    let elapsed = jobs.iter().map(|job| job.elapsed).sum::<Duration>();
    let scan_wait = jobs.iter().map(|job| job.scan_wait).sum::<Duration>();
    let write = jobs
        .iter()
        .map(ExportJobStats::write_time)
        .sum::<Duration>();
    let jobs_wall = wall.saturating_sub(pack_finish.unwrap_or_default());
    let busy_workers = if jobs_wall.is_zero() {
        0.0
    } else {
        elapsed.as_secs_f64() / jobs_wall.as_secs_f64()
    };
    let mut summary = format!(
        "Export to {location} finished: jobs={}, parallelism={parallelism}, rows={rows}, bytes={}, wall={wall:.3?}, throughput={}/s, sum_elapsed={elapsed:.3?}, avg_busy_workers={busy_workers:.2}, utilization={:.1}%, sum_scan_wait={scan_wait:.3?}, sum_write={write:.3?}",
        jobs.len(),
        ReadableSize(bytes),
        throughput(bytes, wall),
        busy_workers * 100.0 / parallelism as f64
    );
    if let Some(pack_finish) = pack_finish {
        summary.push_str(&format!(
            ", jobs_wall={jobs_wall:.3?}, pack_finish={pack_finish:.3?}"
        ));
    }
    let mut slowest = jobs.iter().collect::<Vec<_>>();
    slowest.sort_by_key(|job| std::cmp::Reverse(job.elapsed));
    summary.push_str(", slowest=[");
    for (i, job) in slowest.into_iter().take(SLOWEST_JOBS).enumerate() {
        if i > 0 {
            summary.push_str("; ");
        }
        summary.push_str(&job.to_string());
    }
    summary.push(']');
    summary
}

fn throughput(bytes: u64, over: Duration) -> ReadableSize {
    if over.is_zero() {
        return ReadableSize(0);
    }
    ReadableSize((bytes as f64 / over.as_secs_f64()) as u64)
}

/// Measures from the consumer's first poll for a batch until the batch is ready,
/// so a pending scan counts as wait, not only the time spent inside `poll_next`.
struct TimedStream {
    inner: SendableRecordBatchStream,
    scan: Arc<ScanTiming>,
    waiting_since: Option<Instant>,
}

impl RecordBatchStream for TimedStream {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.inner.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.inner.metrics()
    }
}

impl Stream for TimedStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let waiting_since = *self.waiting_since.get_or_insert_with(Instant::now);
        let poll = self.inner.as_mut().poll_next(cx);
        if let Poll::Ready(item) = &poll {
            self.waiting_since = None;
            self.scan.add_wait(waiting_since.elapsed());
            if let Some(Ok(batch)) = item
                && batch.num_rows() > 0
            {
                let _ = self.scan.first_batch.set(self.scan.started.elapsed());
            }
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use common_recordbatch::RecordBatchStreamWrapper;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::Int32Vector;
    use futures::StreamExt;

    use super::*;

    fn batch(schema: &SchemaRef, rows: usize) -> RecordBatch {
        RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_vec(vec![1; rows])) as _],
        )
        .unwrap()
    }

    fn job(name: &str, rows: usize, elapsed: u64, scan_wait: u64) -> ExportJobStats {
        ExportJobStats {
            name: name.to_string(),
            rows,
            bytes: rows as u64 * 1024 * 1024,
            elapsed: Duration::from_secs(elapsed),
            first_batch: None,
            scan_wait: Duration::from_secs(scan_wait),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn timed_stream_counts_scan_wait_and_first_batch() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "value",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let delayed = futures::stream::iter([(1, 0), (2, 3), (4, 2)]).then({
            let schema = schema.clone();
            move |(delay, rows)| {
                let schema = schema.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(delay)).await;
                    Ok::<_, common_recordbatch::error::Error>(batch(&schema, rows))
                }
            }
        });
        let stream = Box::pin(RecordBatchStreamWrapper::new(
            schema.clone(),
            delayed.boxed(),
        ));

        let timer = ExportJobTimer::start();
        timer.scan(tokio::time::sleep(Duration::from_secs(5))).await;
        let mut stream = timer.wrap(stream);
        assert_eq!(stream.schema(), schema);
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
            // Time the writer spends between polls is write side, not scan wait.
            tokio::time::sleep(Duration::from_secs(10)).await;
        }

        let stats = timer.finish("t".to_string(), rows);
        assert_eq!(stats.rows, 5);
        // Open 5s, then the empty batch after 1s and the first rows 2s after that write.
        assert_eq!(stats.first_batch, Some(Duration::from_secs(5 + 1 + 10 + 2)));
        assert_eq!(stats.scan_wait, Duration::from_secs(5 + 1 + 2 + 4));
        assert_eq!(stats.elapsed, Duration::from_secs(5 + 1 + 2 + 4 + 3 * 10));
        assert_eq!(stats.write_time(), Duration::from_secs(3 * 10));
    }

    #[test]
    fn summary_totals_and_slowest_order() {
        let jobs = (1..=7)
            .map(|i| job(&format!("t{i}"), i, i as u64 * 10, i as u64))
            .collect::<Vec<_>>();
        let summary = format_export_summary(
            "s3://bucket/dir/",
            &jobs,
            4,
            Duration::from_secs(112),
            Some(Duration::from_secs(32)),
        );
        // 280s of job time over the 80s before pack finish is 3.5 busy workers out of 4,
        // while throughput covers the whole 112s.
        assert!(summary.starts_with(
            "Export to s3://bucket/dir/ finished: jobs=7, parallelism=4, rows=28, bytes=28.0MiB, wall=112.000s, throughput=256.0KiB/s, sum_elapsed=280.000s, avg_busy_workers=3.50, utilization=87.5%, sum_scan_wait=28.000s, sum_write=252.000s, jobs_wall=80.000s, pack_finish=32.000s, slowest=["
        ));
        let slowest = summary.split_once("slowest=[").unwrap().1;
        let names = slowest
            .split("; ")
            .map(|entry| entry.split_once(':').unwrap().0)
            .collect::<Vec<_>>();
        assert_eq!(names, ["t7", "t6", "t5", "t4", "t3"]);
        assert!(slowest.starts_with(
            "t7: rows=7, bytes=7.0MiB, elapsed=70.000s, throughput=102.4KiB/s, first_batch=none, scan_wait=7.000s, write=63.000s"
        ));

        let summary = format_export_summary("dir/", &jobs[..1], 8, Duration::from_secs(10), None);
        assert!(!summary.contains("pack_finish"));
        // One 10s job cannot keep more than one of eight workers busy.
        assert!(summary.contains("avg_busy_workers=1.00, utilization=12.5%"));

        let summary = format_export_summary("dir/", &[], 1, Duration::ZERO, None);
        assert!(summary.contains(
            "throughput=0B/s, sum_elapsed=0.000ns, avg_busy_workers=0.00, utilization=0.0%"
        ));
    }

    #[test]
    fn warns_only_when_requested_parallelism_exceeds_jobs() {
        let requested = HashMap::from([("parallelism".to_string(), "8".to_string())]);
        assert_eq!(
            idle_parallelism_warning("dir/", &requested, 8, 1).as_deref(),
            Some("Export to dir/: parallelism=8 exceeds jobs=1, so 7 job slots stay idle")
        );
        assert_eq!(idle_parallelism_warning("dir/", &requested, 8, 8), None);
        // The CPU-count default is not a request.
        assert_eq!(
            idle_parallelism_warning("dir/", &HashMap::new(), 8, 1),
            None
        );
    }
}
