"""Coldline.

===================

File:              src/worker/metrics.py
Component:         Worker — Metrics
Purpose:           Define bounded Prometheus metrics for exception processing.
Interacts With:    Redis Streams, domain, ports, and adapters
Sprint/Task:       Sprint 1 — Project 1 (Task 1.3 repair)
Concepts:          Background processing, retries, idempotency
Tools:             Python 3.12, Prometheus

Task 1.3 repair notes
---------------------
* Unit: the histogram name ends in ``_seconds``, so every observation is in
  seconds (Prometheus base-unit convention). The previous version multiplied
  by 1000 and stored milliseconds, which pushed every sample into ``+Inf``.
* Cardinality: the ``request_id`` label was removed. A per-exception label
  creates a new time series for every job, which is unbounded. Per-request
  identity belongs in traces and logs, which already carry
  ``coldline.exception_id``.
"""

from datetime import datetime

from prometheus_client import Counter, Gauge, Histogram

JOBS = Counter(
    "coldline_exception_jobs_total",
    "Count terminal exception jobs.",
)
QUEUE_DEPTH = Gauge(
    "coldline_job_queue_stream_length",
    "Report the current Redis Stream length.",
)
QUEUE_PENDING = Gauge(
    "coldline_job_queue_pending_messages",
    "Report the current Redis consumer-group pending count.",
)
# No labels: one bounded aggregate series. Bucket bounds are in seconds and
# bracket the observed ~0.3 s local processing time; the dashboard guard
# expression depends on the le="5.0" bucket, so the bounds are unchanged.
PROCESSING_DURATION = Histogram(
    "coldline_exception_processing_duration_seconds",
    "Measure accepted-to-terminal exception duration in seconds.",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)


def observe_processing_duration(accepted_at: datetime, completed_at: datetime) -> None:
    """Record one accepted-to-terminal duration in seconds.

    Both arguments must be timezone-aware. Negative intervals (clock skew
    between API and worker hosts) are clamped to zero rather than recorded.
    """
    elapsed_seconds = max(0.0, (completed_at - accepted_at).total_seconds())
    PROCESSING_DURATION.observe(elapsed_seconds)
