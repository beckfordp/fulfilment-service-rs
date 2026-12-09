# Spec: fulfilment observability (FUL-O1..O18)

tests/contract `docs/behaviours.md` fulfilment-service, kind observability (the rows name each family, its labels and the dashboards/rules reading it). Served on `FULFILMENT_SERVICE_METRICS_PORT` (default 9090, as Scala).

As the Scala `FulfilmentJourneyMetrics`: `fulfilment.tasks` on a created (not redelivered) task, `fulfilment.transitions{from,to}` and `fulfilment.step.duration{from,to}` (Scala `stepBuckets`) per move, from the row read under the lock; `reconciliation.flags.recorded{reason}`. `fulfilment.backlog.size{state}` / `.oldest_age_seconds{state}` for PENDING, PICKING, PACKED (0 when empty) sampled every 5 s (same query as Scala). The order-service client already recorded `purerest.*`; now served. Pool `fulfilment`.
