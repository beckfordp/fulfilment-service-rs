// SPDX-License-Identifier: MIT

//! Fulfilment-journey telemetry: tasks, transitions with their time in state,
//! flags, and the backlog gauges.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use fulfilment_service::domain::{Address, FulfilmentState, Task};
use fulfilment_service::journey::{BacklogGauges, Journey, sample};
use fulfilment_service::store::StoreError;
use telemetry::metrics::Metrics;
use time::macros::datetime;
use tokio::sync::watch;
use uuid::Uuid;

fn task(state: FulfilmentState, at: time::OffsetDateTime) -> Task {
    Task {
        order_id: Uuid::nil(),
        state,
        items: Vec::new(),
        shipping_address: Address {
            line1: "1".to_owned(),
            line2: None,
            city: "c".to_owned(),
            postal_code: "p".to_owned(),
            country: "GB".to_owned(),
        },
        tracking_no: None,
        carrier: None,
        failure_reason: None,
        created_at: at,
        updated_at: at,
    }
}

#[test]
fn a_transition_counts_from_and_to_and_records_its_time_in_state() {
    let metrics = Metrics::new("f");
    let journey = Journey::new(&metrics);
    journey.created();
    journey.moved(
        &task(FulfilmentState::Pending, datetime!(2026-12-09 10:00:00 UTC)),
        &task(FulfilmentState::Picking, datetime!(2026-12-09 10:00:30 UTC)),
    );
    journey.flagged("cancel_after_dispatch");
    let text = metrics.render();
    for series in [
        r#"fulfilment_tasks_total{otel_scope_name="f"} 1"#,
        r#"fulfilment_transitions_total{from="PENDING",otel_scope_name="f",to="PICKING"} 1"#,
        r#"fulfilment_step_duration_seconds_sum{from="PENDING",otel_scope_name="f",to="PICKING"} 30"#,
        r#"reconciliation_flags_recorded_total{otel_scope_name="f",reason="cancel_after_dispatch"} 1"#,
    ] {
        assert!(text.contains(series), "{series} in\n{text}");
    }
}

#[test]
fn every_open_state_is_reported_zero_when_empty() {
    let metrics = Metrics::new("f");
    BacklogGauges::new(&metrics).set(
        &[(
            FulfilmentState::Picking,
            2,
            Some(datetime!(2026-12-09 10:00:00 UTC)),
        )],
        datetime!(2026-12-09 10:00:10 UTC),
    );
    let text = metrics.render();
    for series in [
        r#"fulfilment_backlog_size{otel_scope_name="f",state="PICKING"} 2"#,
        r#"fulfilment_backlog_size{otel_scope_name="f",state="PENDING"} 0"#,
        r#"fulfilment_backlog_size{otel_scope_name="f",state="PACKED"} 0"#,
        r#"fulfilment_backlog_oldest_age_seconds{otel_scope_name="f",state="PICKING"} 10"#,
        r#"fulfilment_backlog_oldest_age_seconds{otel_scope_name="f",state="PENDING"} 0"#,
    ] {
        assert!(text.contains(series), "{series} in\n{text}");
    }
}

#[tokio::test]
async fn sampling_stops_when_told_and_survives_a_failed_read() {
    let metrics = Metrics::new("f");
    let (stop, stopped) = watch::channel(false);
    let sampler = tokio::spawn(sample(
        BacklogGauges::new(&metrics),
        Duration::from_millis(10),
        || async { Err::<Vec<_>, _>(StoreError::Database(sqlx::Error::PoolTimedOut)) },
        stopped,
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(1), sampler)
        .await
        .expect("stops")
        .unwrap();
    assert!(!metrics.render().contains("fulfilment_backlog_size"));
}
