// SPDX-License-Identifier: MIT

//! Fulfilment-journey telemetry as the Scala `FulfilmentJourneyMetrics` and
//! `BacklogGauges` record it (gluon's dispatch dashboard and Christmas-rush
//! overview read them): tasks created, each transition and the time spent in
//! the state it left, reconciliation flags, and the open backlog per state
//! sampled as gauges.

use std::time::Duration;

use telemetry::metrics::{Counter, Gauge, Histogram, Metrics};
use time::OffsetDateTime;
use tokio::sync::watch;

use crate::domain::{FulfilmentState, Task};
use crate::store::StoreError;

/// How often the backlog gauges are re-read (Prometheus scrapes every 5 s;
/// Scala reads them at each scrape).
pub const SAMPLE_EVERY: Duration = Duration::from_secs(5);

/// The Scala `stepBuckets`: 1 s – 1 d.
pub const STEP_BUCKETS: [f64; 14] = [
    1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 21600.0, 43200.0,
    86400.0,
];

/// The open states the backlog reports, each even when empty.
pub const OPEN: [FulfilmentState; 3] = [
    FulfilmentState::Pending,
    FulfilmentState::Picking,
    FulfilmentState::Packed,
];

/// The journey's instruments.
#[derive(Debug, Clone)]
pub struct Journey {
    created: Counter,
    transitions: Counter,
    step: Histogram,
    flags: Counter,
}

impl Journey {
    /// Over `metrics`.
    #[must_use]
    pub fn new(metrics: &Metrics) -> Self {
        Self {
            created: metrics.counter("fulfilment.tasks"),
            transitions: metrics.counter("fulfilment.transitions"),
            step: metrics.histogram("fulfilment.step.duration", "s", &STEP_BUCKETS),
            flags: metrics.counter("reconciliation.flags.recorded"),
        }
    }

    /// A task created (not a redelivery's existing one).
    pub fn created(&self) {
        self.created.add(1, &[]);
    }

    /// `before` moved to `after`: counted by `from`/`to`, its time in `from` recorded.
    pub fn moved(&self, before: &Task, after: &Task) {
        let labels = [
            ("from", before.state.as_str()),
            ("to", after.state.as_str()),
        ];
        self.transitions.add(1, &labels);
        let seconds = (after.updated_at - before.updated_at)
            .as_seconds_f64()
            .max(0.0);
        self.step.record(seconds, &labels);
    }

    /// A reconciliation flag recorded with `reason`.
    pub fn flagged(&self, reason: &str) {
        self.flags.add(1, &[("reason", reason)]);
    }
}

/// One open state's backlog: how many tasks and when the oldest entered it.
pub type Backlog = (FulfilmentState, i64, Option<OffsetDateTime>);

/// `fulfilment.backlog.size{state}` and `fulfilment.backlog.oldest_age{state}` (s).
#[derive(Debug, Clone)]
pub struct BacklogGauges {
    size: Gauge,
    oldest_age: Gauge,
}

impl BacklogGauges {
    /// Over `metrics`.
    #[must_use]
    pub fn new(metrics: &Metrics) -> Self {
        Self {
            size: metrics.gauge("fulfilment.backlog.size"),
            oldest_age: metrics.gauge("fulfilment.backlog.oldest_age_seconds"),
        }
    }

    /// Records every open state at `now`: those `rows` lack read 0.
    #[allow(clippy::cast_precision_loss)]
    pub fn set(&self, rows: &[Backlog], now: OffsetDateTime) {
        for state in OPEN {
            let (size, oldest) = rows
                .iter()
                .find(|(s, _, _)| *s == state)
                .map_or((0, None), |(_, n, at)| (*n, *at));
            let label = [("state", state.as_str())];
            self.size.set(size as f64, &label);
            let age = oldest.map_or(0.0, |at| (now - at).as_seconds_f64().max(0.0));
            self.oldest_age.set(age, &label);
        }
    }
}

/// Re-reads the backlog with `read` every `every` until `stop` is set (a
/// failed read leaves the last values).
pub async fn sample<F, Fut>(
    gauges: BacklogGauges,
    every: Duration,
    read: F,
    mut stop: watch::Receiver<bool>,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<Backlog>, StoreError>>,
{
    loop {
        if let Ok(rows) = read().await {
            gauges.set(&rows, OffsetDateTime::now_utc());
        }
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            _ = stop.wait_for(|stop| *stop) => return,
        }
    }
}
