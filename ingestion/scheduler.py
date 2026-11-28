"""Scheduler for periodic incremental CFPB complaint ingestion."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

import schedule

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from ingestion.api_collector import run_api_collection

logger = logging.getLogger(__name__)


def run_scheduled_job() -> dict | None:
    """Execute one incremental API collection cycle without crashing the scheduler loop."""
    logger.info("Starting scheduled CFPB API collection run.")
    try:
        result = run_api_collection()
        logger.info(
            "Collection finished: run_id=%s status=%s records=%s watermark_advanced=%s",
            result.get("run_id"),
            result.get("status"),
            result.get("records_fetched"),
            result.get("watermark_advanced"),
        )
        return result
    except Exception:
        logger.exception("Unhandled error during scheduled API collection.")
        return None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for scheduler."""
    parser = argparse.ArgumentParser(
        description="Schedule incremental CFPB API collection every 24 hours."
    )
    parser.add_argument(
        "--run-now",
        action="store_true",
        help="Execute one collection run immediately and exit.",
    )
    parser.add_argument(
        "--interval-hours",
        type=int,
        default=24,
        help="Schedule interval in hours (default: 24).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for scheduler."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args(argv)

    if args.run_now:
        result = run_scheduled_job()
        if result and result.get("status") in {"SUCCESS", "SUCCESS_EMPTY"}:
            return 0
        return 1

    schedule.every(args.interval_hours).hours.do(run_scheduled_job)
    logger.info("Scheduler active: running every %d hours. Press Ctrl+C to stop.", args.interval_hours)
    try:
        while True:
            schedule.run_pending()
            time.sleep(60)
    except KeyboardInterrupt:
        logger.info("Scheduler stopped by user.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
