"""Coldline.

===================

File:              src/worker/runtime.py
Component:         Worker — Runtime
Purpose:           Run the provider-neutral worker loop after composition is complete.
Interacts With:    Redis Streams, domain, ports, and adapters
Sprint/Task:       Sprint 1 — Project 1 (Task 1.3 repair)
Concepts:          Background processing, retries, idempotency
Tools:             Python 3.12, OpenTelemetry

Task 1.3 repair notes
---------------------
* The worker extracts the publisher's W3C Trace Context from
  ``delivery.trace_carrier`` and starts ``coldline.process_exception`` as a
  child of ``job_queue.publish``, so API and worker spans share one trace ID.
* The completion time is taken as soon as the use case returns (terminal
  state already persisted), before ``XACK``, so acknowledgement latency is
  not counted as processing time.
* The duration metric is recorded without a per-request label.
"""

import asyncio
import logging
from datetime import UTC, datetime

from opentelemetry import propagate, trace

from domain.contracts import JobDelivery
from ports import JobQueue
from worker.metrics import JOBS, QUEUE_DEPTH, QUEUE_PENDING, observe_processing_duration
from worker.use_cases import ProcessingDisposition, WorkerApplication

LOGGER = logging.getLogger(__name__)

_ACK_DISPOSITIONS = frozenset(
    {
        ProcessingDisposition.ACK,
        ProcessingDisposition.ACK_EXISTING,
        ProcessingDisposition.ACK_MISSING,
    }
)


async def run_loop(
    queue: JobQueue,
    application: WorkerApplication,
    tracer: trace.Tracer,
    *,
    stale_message_ms: int,
    transport_error_backoff_seconds: float = 1.0,
) -> None:
    """Consume recoverable pending work before waiting for new jobs.

    Every loop first checks for a message left pending by an interrupted worker.
    Unexpected delivery errors are logged and left pending, allowing the bounded
    recovery path to retry them instead of losing the job.
    """
    while True:
        try:
            delivery = await queue.claim_stale(minimum_idle_ms=stale_message_ms)
            if delivery is None:
                delivery = await queue.read(block_ms=1000)
            await _update_queue_metrics(queue)
        except Exception:
            LOGGER.exception("queue operation failed; retrying the worker loop")
            await asyncio.sleep(transport_error_backoff_seconds)
            continue
        if delivery is not None:
            try:
                await _process_delivery(delivery, queue, application, tracer)
            except Exception:
                LOGGER.exception(
                    "delivery failed exception_id=%s message_id=%s; leaving it pending",
                    delivery.job.exception_id,
                    delivery.message_id,
                )


async def _process_delivery(
    delivery: JobDelivery,
    queue: JobQueue,
    application: WorkerApplication,
    tracer: trace.Tracer,
) -> None:
    """Run one use-case attempt and acknowledge only a safe disposition.

    ``RETRY`` leaves the message pending. Both acknowledgement dispositions mean
    that durable state already makes another side effect unnecessary.
    """
    attributes: dict[str, str | int] = {
        "coldline.exception_id": delivery.job.exception_id,
        "coldline.message_id": delivery.message_id,
        "coldline.delivery_count": delivery.delivery_count,
    }
    # An empty carrier (entries published before the repair) yields an empty
    # context, so the span falls back to a new root exactly as before.
    parent_context = propagate.extract(delivery.trace_carrier or {})
    with tracer.start_as_current_span(
        "coldline.process_exception",
        context=parent_context,
        attributes=attributes,
    ):
        disposition = await application.process(
            delivery.job,
            delivery_count=delivery.delivery_count,
        )
        # The use case has already persisted the terminal state here.
        completed_at = datetime.now(UTC)
        if disposition in _ACK_DISPOSITIONS:
            await queue.acknowledge(delivery.message_id)
        if disposition is ProcessingDisposition.ACK_MISSING:
            LOGGER.warning(
                "acknowledging orphaned job exception_id=%s message_id=%s",
                delivery.job.exception_id,
                delivery.message_id,
            )
        if disposition is ProcessingDisposition.ACK:
            JOBS.inc()
            observe_processing_duration(delivery.job.accepted_at, completed_at)
        LOGGER.info(
            "processed exception_id=%s disposition=%s",
            delivery.job.exception_id,
            disposition.value,
        )


async def _update_queue_metrics(queue: JobQueue) -> None:
    """Refresh bounded queue diagnostic signals."""
    QUEUE_DEPTH.set(await queue.queue_depth())
    QUEUE_PENDING.set(await queue.pending_count())