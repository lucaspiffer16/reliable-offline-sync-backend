# Dashboard PromQL Queries

PromQL starting points for the dashboards in [`docs/architecture/18-observability-dashboards.md`](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/18-observability-dashboards.md). Scrape the API listener (`127.0.0.1:9090/metrics` default) and worker listener (`127.0.0.1:9091/metrics` default) as separate targets; aggregate across both without job/instance labels where noted.

## Dashboard 1: Executive Reliability Overview

```promql
# Sync freshness p95 (successful sync requests)
histogram_quantile(0.95, sum(rate(sync_request_duration_seconds_bucket{outcome="success"}[5m])) by (le))

# Sync success ratio
sum(rate(sync_request_duration_seconds_count{outcome="success"}[5m]))
/
sum(rate(sync_request_duration_seconds_count[5m]))

# Image/media processing latency p95
histogram_quantile(0.95, sum(rate(media_job_duration_seconds_bucket[5m])) by (le))

# DLQ depth and placements
media_queue_depth{queue="media.process.dlq"}
sum(increase(media_dlq_placements_total[5m]))

# Conflict rate (15m over all commit outcomes)
sum(rate(sync_commit_requests_total{outcome="conflict"}[15m]))
/
sum(rate(sync_commit_requests_total[15m]))
```

## Dashboard 2: Sync Pipeline Health

```promql
# API requests per second by route
sum(rate(http_requests_total[5m])) by (route)

# Sync request latency p50/p95 by operation
histogram_quantile(0.95, sum(rate(sync_request_duration_seconds_bucket{outcome="success"}[5m])) by (le, operation))
histogram_quantile(0.50, sum(rate(sync_request_duration_seconds_bucket{outcome="success"}[5m])) by (le, operation))

# Commit outcomes
sum(rate(sync_commit_requests_total[5m])) by (outcome)

# RESYNC_REQUIRED rate
sum(rate(sync_resync_required_total[5m]))

# Conflict records by reason
sum(rate(sync_conflict_records_total[5m])) by (reason)

# PostgreSQL commit failure rate
sum(rate(sync_pg_commit_failures_total[5m]))
/
sum(rate(sync_pg_commit_attempts_total[5m]))
```

## Dashboard 3: Data Consistency and Reconciliation

```promql
# Latest reconciliation drift
sync_reconciliation_drift_ratio
sync_reconciliation_drift_markers
sum(rate(sync_reconciliation_runs_total[15m])) by (outcome)
```

Reconciliation gauges update when `syncpush.Service.ReconcileTenant` runs (tests/future scheduler in the slice).

## Dashboard 4: Media Processing Operations

```promql
# Upload validation failure rate by reason
sum(rate(upload_validation_failed_total[10m])) by (reason)

# Upload validation failure ratio
sum(rate(upload_validation_failed_total[10m]))
/
(
  sum(rate(upload_validation_failed_total[10m]))
  +
  sum(rate(upload_validation_passed_total[10m]))
)

# Queue age and depth
media_queue_age_seconds{queue="media.process"}
media_queue_depth

# Worker outcomes and retries
sum(rate(media_jobs_total[5m])) by (outcome)
sum(rate(media_retries_total[5m])) by (cause)
sum(rate(media_dlq_placements_total[5m])) by (reason)
```

## Dashboard 5: Tenant and Release Context

The slice exposes bounded label sets rather than tenant/client-version labels on these counters. Use request logs/audit events (tenant, request_id, device_id) together with aggregate metrics for scoping. Per-tenant metric labels remain deferred until tenant tiers exist.
