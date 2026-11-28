"""Incremental API collector for the CFPB Consumer Complaint Search API v1."""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import boto3
import requests
from botocore.client import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CFPB_API_BASE_URL = (
    "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
)
DEFAULT_WATERMARK_PATH = ROOT_DIR / "config" / "watermark.json"
DEFAULT_RUN_LOG_PATH = ROOT_DIR / "docs" / "run_logs" / "ingestion_runs.jsonl"
TARGET_PRODUCT = "Checking or savings account"

DEFAULT_PAGE_SIZE = 1000
MAX_OFFSET_LIMIT = 10000
MAX_RETRIES = 3
REQUEST_TIMEOUT = 30
RETRY_BACKOFF_SECONDS = 2.0
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

logger = logging.getLogger(__name__)


def create_s3_client(
    endpoint_url: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
):
    """Create a boto3 S3 client configured for MinIO path-style access."""
    load_dotenv(ROOT_DIR / ".env")
    endpoint = endpoint_url or os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    aws_access_key = access_key or os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    aws_secret_key = secret_key or os.getenv("MINIO_SECRET_KEY", "minioadmin")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket_exists(s3_client: Any, bucket: str) -> None:
    """Create the target bucket if it does not already exist."""
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchBucket", "NotFound"}:
            s3_client.create_bucket(Bucket=bucket)
        else:
            raise


def load_watermark(watermark_path: Path = DEFAULT_WATERMARK_PATH) -> dict[str, Any]:
    """Load watermark state JSON from disk."""
    with open(watermark_path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def save_watermark(watermark_path: Path, watermark_data: dict[str, Any]) -> None:
    """Persist watermark state JSON to disk."""
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    watermark_path.write_text(
        json.dumps(watermark_data, indent=2) + "\n", encoding="utf-8"
    )


def compute_date_window(
    watermark: dict[str, Any],
    start_date_override: str | None = None,
    end_date_override: str | None = None,
    reference_date: date | None = None,
) -> tuple[date, date]:
    """Compute inclusive (start_date, end_date) using overlap window or CLI overrides."""
    if start_date_override:
        start = date.fromisoformat(start_date_override)
    else:
        last_successful = date.fromisoformat(watermark["last_successful_date"])
        overlap_days = int(watermark.get("overlap_days", 3))
        start = last_successful - timedelta(days=overlap_days)

    if end_date_override:
        end = date.fromisoformat(end_date_override)
    else:
        end = reference_date or datetime.now(timezone.utc).date()

    if start > end:
        raise ValueError(f"Computed start_date ({start}) is after end_date ({end}).")

    return start, end


def generate_run_id(now_utc: datetime | None = None) -> str:
    """Generate a unique, sortable run_id for immutable raw API landing folders."""
    ts = now_utc or datetime.now(timezone.utc)
    return f"{ts.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"


def extract_hits_and_total(payload: dict[str, Any]) -> tuple[list[dict[str, Any]], int]:
    """Extract hit records and total count from a CFPB Search API response payload."""
    hits_obj = payload.get("hits", {})
    if isinstance(hits_obj, list):
        return hits_obj, len(hits_obj)

    records = hits_obj.get("hits", [])
    total_raw = hits_obj.get("total", len(records))
    if isinstance(total_raw, dict):
        total = int(total_raw.get("value", len(records)))
    else:
        total = int(total_raw)
    return records, total


def fetch_page_with_retries(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    max_retries: int = MAX_RETRIES,
    timeout: int = REQUEST_TIMEOUT,
    backoff_seconds: float = RETRY_BACKOFF_SECONDS,
) -> dict[str, Any]:
    """Fetch a single API page with bounded retries for transient HTTP/network failures."""
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code in RETRYABLE_STATUS_CODES:
                raise requests.exceptions.HTTPError(
                    f"Retryable HTTP {response.status_code} from CFPB API",
                    response=response,
                )
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as exc:
            last_error = exc
            status_code = exc.response.status_code if exc.response is not None else None
            if status_code is not None and status_code not in RETRYABLE_STATUS_CODES:
                raise
        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.RequestException,
            ValueError,
        ) as exc:
            last_error = exc

        if attempt < max_retries:
            logger.warning(
                "Attempt %d/%d failed (%s). Retrying...",
                attempt,
                max_retries,
                last_error,
            )
            if backoff_seconds > 0:
                time.sleep(backoff_seconds * (2 ** (attempt - 1)))

    raise RuntimeError(
        f"CFPB API request failed after {max_retries} attempts: {last_error}"
    ) from last_error


def append_run_log(run_log_path: Path, run_metadata: dict[str, Any]) -> None:
    """Append a structured run metadata record to the local JSONL log."""
    run_log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(run_log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(run_metadata) + "\n")


def collect_sub_window(
    http: requests.Session,
    api_url: str,
    sub_start: date,
    sub_end: date,
    target_product: str | None,
    page_size: int,
    max_retries: int,
    backoff_seconds: float,
    client: Any,
    target_bucket: str,
    run_prefix: str,
    page_counter_ref: list[int],
    s3_keys: list[str],
    deep_limit: int = MAX_OFFSET_LIMIT,
) -> tuple[int, int, bool]:
    """Collect complaints for a sub-window.

    If hits exceed deep_limit (10,000) and window > 1 day, automatically splits into
    day-by-day sub-windows to stay well under the 10,000-record pagination ceiling.
    Returns: (records_fetched, total_hits_reported, had_empty_page)
    """
    params: dict[str, Any] = {
        "date_received_min": sub_start.isoformat(),
        "date_received_max": sub_end.isoformat(),
        "size": page_size,
        "frm": 0,
        "sort": "created_date_desc",
    }
    if target_product is not None:
        params["product"] = target_product

    # Probe first page to check total hits
    first_payload = fetch_page_with_retries(
        http,
        api_url,
        params=params,
        max_retries=max_retries,
        backoff_seconds=backoff_seconds,
    )
    first_hits, total_hits = extract_hits_and_total(first_payload)

    # If hits exceed 10,000 and the window spans multiple days, split day by day
    if total_hits > deep_limit and sub_start < sub_end:
        logger.info(
            "Total hits (%d) exceed %d for range %s..%s. Splitting into day-by-day sub-windows.",
            total_hits,
            deep_limit,
            sub_start,
            sub_end,
        )
        total_records = 0
        sum_hits_reported = 0
        curr_day = sub_start
        all_empty = True
        while curr_day <= sub_end:
            sub_records, sub_reported, sub_empty = collect_sub_window(
                http=http,
                api_url=api_url,
                sub_start=curr_day,
                sub_end=curr_day,
                target_product=target_product,
                page_size=page_size,
                max_retries=max_retries,
                backoff_seconds=backoff_seconds,
                client=client,
                target_bucket=target_bucket,
                run_prefix=run_prefix,
                page_counter_ref=page_counter_ref,
                s3_keys=s3_keys,
                deep_limit=deep_limit,
            )
            total_records += sub_records
            sum_hits_reported += sub_reported
            if not sub_empty:
                all_empty = False
            curr_day += timedelta(days=1)
        return total_records, sum_hits_reported, all_empty

    # Save first page
    page_counter_ref[0] += 1
    page_num = page_counter_ref[0]
    page_key = f"{run_prefix}/response_page_{page_num}.json"
    client.put_object(
        Bucket=target_bucket,
        Key=page_key,
        Body=json.dumps(first_payload).encode("utf-8"),
        ContentType="application/json",
    )
    s3_keys.append(page_key)

    if not first_hits:
        return 0, 0, True

    records_fetched = len(first_hits)
    frm = page_size

    # Paginate remaining pages for this sub-window (capping offset to deep_limit)
    while frm < total_hits and frm + page_size <= deep_limit:
        next_params = dict(params)
        next_params["frm"] = frm
        payload = fetch_page_with_retries(
            http,
            api_url,
            params=next_params,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
        )
        hits, _ = extract_hits_and_total(payload)
        if not hits:
            break

        page_counter_ref[0] += 1
        page_num = page_counter_ref[0]
        page_key = f"{run_prefix}/response_page_{page_num}.json"
        client.put_object(
            Bucket=target_bucket,
            Key=page_key,
            Body=json.dumps(payload).encode("utf-8"),
            ContentType="application/json",
        )
        s3_keys.append(page_key)
        records_fetched += len(hits)

        if len(hits) < page_size:
            break
        frm += page_size

    return records_fetched, total_hits, False


def run_api_collection(
    start_date: str | None = None,
    end_date: str | None = None,
    watermark_path: Path = DEFAULT_WATERMARK_PATH,
    run_log_path: Path = DEFAULT_RUN_LOG_PATH,
    s3_client: Any = None,
    session: requests.Session | None = None,
    base_url: str | None = None,
    bucket: str | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_retries: int = MAX_RETRIES,
    backoff_seconds: float = RETRY_BACKOFF_SECONDS,
    reference_date: date | None = None,
    ingest_date: str | None = None,
    product: str | None = TARGET_PRODUCT,
) -> dict[str, Any]:
    """Run one incremental CFPB API collection cycle with watermark & run logging."""
    load_dotenv(ROOT_DIR / ".env")
    api_url = base_url or os.getenv("CFPB_API_BASE_URL", DEFAULT_CFPB_API_BASE_URL)
    target_bucket = bucket or os.getenv("MINIO_BUCKET", "cfpb-raw")

    started_at = datetime.now(timezone.utc)
    ingest_date_str = ingest_date or started_at.date().isoformat()
    run_id = generate_run_id(started_at)
    run_prefix = f"raw/cfpb/api/ingest_date={ingest_date_str}/run_id={run_id}"

    watermark = load_watermark(watermark_path)
    window_start, window_end = compute_date_window(
        watermark,
        start_date_override=start_date,
        end_date_override=end_date,
        reference_date=reference_date,
    )

    client = s3_client or create_s3_client()
    http = session or requests.Session()

    pages_fetched = 0
    records_fetched = 0
    total_hits_reported = 0
    s3_keys: list[str] = []
    status = "FAILED"
    error_message: str | None = None
    watermark_advanced = False
    previous_watermark = watermark["last_successful_date"]
    new_watermark = previous_watermark

    request_params = {
        "date_received_min": window_start.isoformat(),
        "date_received_max": window_end.isoformat(),
        "size": page_size,
        "product": product,
        "sort": "created_date_desc",
    }

    try:
        ensure_bucket_exists(client, target_bucket)
        page_counter_ref = [0]

        records_fetched, total_hits_reported, is_empty = collect_sub_window(
            http=http,
            api_url=api_url,
            sub_start=window_start,
            sub_end=window_end,
            target_product=product,
            page_size=page_size,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
            client=client,
            target_bucket=target_bucket,
            run_prefix=run_prefix,
            page_counter_ref=page_counter_ref,
            s3_keys=s3_keys,
            deep_limit=MAX_OFFSET_LIMIT,
        )
        pages_fetched = page_counter_ref[0]

        if is_empty and records_fetched == 0:
            status = "SUCCESS_EMPTY"
        else:
            status = "SUCCESS"

        if status in {"SUCCESS", "SUCCESS_EMPTY"}:
            prev_date = date.fromisoformat(previous_watermark)
            candidate_date = max(prev_date, window_end)
            watermark["last_successful_date"] = candidate_date.isoformat()
            save_watermark(watermark_path, watermark)
            watermark_advanced = True
            new_watermark = watermark["last_successful_date"]

    except Exception as exc:
        status = "FAILED"
        error_message = str(exc)
        logger.error("API collection run %s failed: %s", run_id, error_message)

    finished_at = datetime.now(timezone.utc)
    run_metadata: dict[str, Any] = {
        "run_id": run_id,
        "ingest_date": ingest_date_str,
        "started_at_utc": started_at.isoformat(),
        "finished_at_utc": finished_at.isoformat(),
        "status": status,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "product": product,
        "request_params": request_params,
        "pages_fetched": pages_fetched,
        "records_fetched": records_fetched,
        "total_hits_reported": total_hits_reported,
        "previous_watermark": previous_watermark,
        "new_watermark": new_watermark,
        "watermark_advanced": watermark_advanced,
        "s3_prefix": run_prefix,
        "s3_keys": s3_keys,
        "error": error_message,
    }

    append_run_log(run_log_path, run_metadata)

    metadata_s3_key = f"{run_prefix}/run_metadata.json"
    try:
        ensure_bucket_exists(client, target_bucket)
        client.put_object(
            Bucket=target_bucket,
            Key=metadata_s3_key,
            Body=json.dumps(run_metadata, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as exc:
        logger.warning(
            "Unable to upload run_metadata.json to MinIO (%s): %s",
            metadata_s3_key,
            exc,
        )

    return run_metadata


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for api_collector."""
    parser = argparse.ArgumentParser(
        description="Incrementally collect CFPB complaints via Search API v1 and land raw pages in MinIO."
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help="Override window start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--end-date",
        type=str,
        default=None,
        help="Override window end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--product",
        type=str,
        default=TARGET_PRODUCT,
        help=f"Filter by product (default: '{TARGET_PRODUCT}'). Set to empty string for all products.",
    )
    parser.add_argument(
        "--watermark-path",
        type=Path,
        default=DEFAULT_WATERMARK_PATH,
        help="Path to watermark.json.",
    )
    parser.add_argument(
        "--run-log-path",
        type=Path,
        default=DEFAULT_RUN_LOG_PATH,
        help="Path to ingestion_runs.jsonl.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for api_collector."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args(argv)
    filter_product = args.product if args.product else None
    result = run_api_collection(
        start_date=args.start_date,
        end_date=args.end_date,
        product=filter_product,
        watermark_path=args.watermark_path,
        run_log_path=args.run_log_path,
    )
    print(json.dumps(result, indent=2))
    return 0 if result["status"] in {"SUCCESS", "SUCCESS_EMPTY"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
