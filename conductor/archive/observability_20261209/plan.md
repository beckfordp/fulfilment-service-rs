# Plan: fulfilment observability

- [x] Task: config `metrics_port`; serve via `telemetry::serve` (traced, metered)
- [x] Task: store timings and pool via `telemetry::metrics::DbMetrics`; journey instruments
- [x] Task: FUL-O1..O18 green in the contract run; ci.sh green

## Review
- Self-review (one-shot): no substantive findings; the 5 s sampler is a copy of payment-service-rs's (two ports; not lifted to gluon-rs yet). `Box::pin` on the lifecycle future. Contract all fulfilment groups 40/40 vs fulfilment-service-rs; ci.sh green (93.4%); cargo update.
