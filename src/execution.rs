use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::OwnedSemaphorePermit;

use crate::bridge::Bridge;

#[derive(Default)]
pub(crate) struct QueueHistogram {
    buckets: [AtomicU64; 7],
    sum_us: AtomicU64,
}

impl QueueHistogram {
    const BOUNDS: [u64; 6] = [100, 1_000, 5_000, 25_000, 100_000, 500_000];
    const LABELS: [&'static str; 7] = ["0.0001", "0.001", "0.005", "0.025", "0.1", "0.5", "+Inf"];

    pub fn record(&self, us: u64) {
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        let index = Self::BOUNDS.partition_point(|bound| *bound < us);
        self.buckets[index].fetch_add(1, Ordering::Relaxed);
    }

    fn render(&self, text: &mut String, labels: &str, stage: &str) {
        let labels = format!("{labels},stage=\"{stage}\"");
        let mut count = 0;
        for (bucket, bound) in self.buckets.iter().zip(Self::LABELS) {
            count += bucket.load(Ordering::Relaxed);
            let _ = writeln!(text, "hutaoapi_http_queue_duration_seconds_bucket{{{labels},le=\"{bound}\"}} {count}");
        }
        let sum = self.sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let _ = writeln!(text, "hutaoapi_http_queue_duration_seconds_count{{{labels}}} {count}");
        let _ = writeln!(text, "hutaoapi_http_queue_duration_seconds_sum{{{labels}}} {sum:.6}");
    }
}

pub(crate) struct RouteQueues {
    labels: String,
    pub bridge: QueueHistogram,
    pub sync: QueueHistogram,
}

impl RouteQueues {
    pub fn new(method: &str, route: &str) -> Self {
        let route = route.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
        Self {
            labels: format!("method=\"{method}\",route=\"{route}\""),
            bridge: QueueHistogram::default(),
            sync: QueueHistogram::default(),
        }
    }

    pub fn render(&self, text: &mut String) {
        self.bridge.render(text, &self.labels, "bridge");
        self.sync.render(text, &self.labels, "sync");
    }
}

pub(crate) struct Signal {
    pub id: u64,
    pub cancelled: AtomicBool,
}

pub(crate) struct CancelOnDrop<'a> {
    pub bridge: &'a Bridge,
    pub signal: Option<Arc<Signal>>,
}

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(signal) = &self.signal {
            signal.cancelled.store(true, Ordering::Release);
            self.bridge.cancel(signal.id);
        }
    }
}

pub(crate) struct JobExecution {
    pub signal: Option<Arc<Signal>>,
    pub _request: Option<OwnedSemaphorePermit>,
    pub _bytes: Option<OwnedSemaphorePermit>,
    pub queue: Option<(Arc<RouteQueues>, Instant)>,
}
