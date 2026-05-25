"""
Optional in-process scheduler — wraps `pipeline.run_once()` in an
APScheduler loop so the system runs as a single long-lived process.

This file is small on purpose. The scheduler is interchangeable: the
same `pipeline.run_once()` works with cron, systemd timers, AWS
EventBridge, or any other "fire a command on a schedule" mechanism.
The default deployment shape we recommend in the README is OS-level
cron / Windows Task Scheduler — this `serve` mode exists for demos
and for environments where a long-running process is preferable.

Why APScheduler over `time.sleep(N)` in a loop:
- Catches up properly if a tick is missed (misfire_grace_time).
- Survives a `pipeline.run_once()` that raises — schedules the next
  tick rather than crashing the process.
- Standard logging hooks for observability.
"""

from __future__ import annotations

import signal
from typing import Callable

from apscheduler.schedulers.blocking import BlockingScheduler  # type: ignore[import]

from .logging_setup import get_logger

log = get_logger(__name__)


def serve(run_once: Callable[[], dict], *, poll_minutes: int) -> None:
    """Run `run_once` immediately, then every `poll_minutes` until SIGINT/SIGTERM.

    `run_once` is expected to be `Pipeline.run_once` — pre-bound to a
    specific Pipeline instance by the caller. Keeping it as a Callable
    here decouples the scheduler from any concrete Pipeline shape.
    """
    scheduler = BlockingScheduler(timezone="UTC")

    def _tick() -> None:
        try:
            summary = run_once()
            log.info("scheduler.tick.done", summary=summary)
        except Exception:  # noqa: BLE001
            # Never let an exception kill the scheduler; the next tick
            # will try again. recover_stuck at the start of run_once
            # cleans up any half-finished work.
            log.exception("scheduler.tick.failed")

    scheduler.add_job(
        _tick,
        trigger="interval",
        minutes=poll_minutes,
        next_run_time=None,             # we manually trigger the first tick below
        max_instances=1,                # never two ticks concurrent
        coalesce=True,                  # if multiple are pending, fire one
        misfire_grace_time=300,         # 5-minute window to catch up a missed tick
        id="pipeline.run_once",
    )

    # Run immediately on startup — no point waiting `poll_minutes` for
    # the first tick after the operator just launched the process.
    log.info("scheduler.starting", poll_minutes=poll_minutes)
    _tick()

    # SIGINT/SIGTERM should shut down cleanly so a Ctrl-C in dev (and a
    # systemd `stop` in prod) don't kill mid-tick.
    def _stop(_sig, _frame) -> None:
        log.info("scheduler.stop_signal")
        scheduler.shutdown(wait=True)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    scheduler.start()
