"""Unit tests for Role 1 ingestion pipeline (mocking HTTP and MinIO)."""

from __future__ import annotations

import csv
import io
import json
import sys
import zipfile
from datetime import date
from pathlib import Path

import pytest
import requests
import responses
from botocore.exceptions import ClientError

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from ingestion.api_collector import (
    MAX_RETRIES,
    TARGET_PRODUCT,
    compute_date_window,
    load_watermark,
    run_api_collection,
)
from ingestion.historical_loader import run_historical_load

TEST_API_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
TEST_BUCKET = "cfpb-raw"


class FakeS3Client:
    """In-memory MinIO/S3 mock that tracks object contents and write counts."""

    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}
        self.write_counts: dict[tuple[str, str], int] = {}

    def head_bucket(self, Bucket: str) -> dict:
        if Bucket not in self.buckets:
            raise ClientError(
                {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket"
            )
        return {}

    def create_bucket(self, Bucket: str) -> dict:
        self.buckets.add(Bucket)
        return {}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs) -> dict:
        if Bucket not in self.buckets:
            self.buckets.add(Bucket)
        data = Body.encode("utf-8") if isinstance(Body, str) else Body
        self.objects[(Bucket, Key)] = data
        self.write_counts[(Bucket, Key)] = self.write_counts.get((Bucket, Key), 0) + 1
        return {}

    def upload_file(self, Filename: str, Bucket: str, Key: str) -> None:
        data = Path(Filename).read_bytes()
        self.put_object(Bucket=Bucket, Key=Key, Body=data)


def _write_watermark(path: Path, last_date: str = "2026-11-01", overlap_days: int = 3) -> Path:
    path.write_text(
        json.dumps({"last_successful_date": last_date, "overlap_days": overlap_days}),
        encoding="utf-8",
    )
    return path


def _make_hit(complaint_id: int, product: str = TARGET_PRODUCT) -> dict:
    return {
        "_id": str(complaint_id),
        "_source": {
            "complaint_id": complaint_id,
            "product": product,
            "sub_product": "Checking account" if product == TARGET_PRODUCT else "Credit card",
            "issue": "Managing an account",
            "sub_issue": "Deposits and withdrawals",
            "date_received": "2026-11-02",
            "date_sent_to_company": "2026-11-02",
            "company": "Example Bank",
            "state": "NY",
            "zip_code": "10001",
            "company_response": "Closed with explanation",
            "timely": "Yes",
            "submitted_via": "Web",
        },
    }


def test_overlap_date_window_calculation():
    """(a) Window starts at last_successful_date - overlap_days and ends at today."""
    watermark = {"last_successful_date": "2026-11-01", "overlap_days": 3}
    start, end = compute_date_window(watermark, reference_date=date(2026, 11, 28))
    assert start == date(2026, 10, 29)
    assert end == date(2026, 11, 28)

    override_start, override_end = compute_date_window(
        watermark,
        start_date_override="2026-11-05",
        end_date_override="2026-11-10",
        reference_date=date(2026, 11, 28),
    )
    assert override_start == date(2026, 11, 5)
    assert override_end == date(2026, 11, 10)


@responses.activate
def test_pagination_across_multiple_pages(tmp_path: Path):
    """(b) Collector paginates across multiple pages and saves every raw JSON page to MinIO."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 3)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    page_1_hits = [_make_hit(i) for i in range(1000)]
    page_2_hits = [_make_hit(i) for i in range(1000, 2000)]
    page_3_hits = [_make_hit(i) for i in range(2000, 2250)]

    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 2250}, "hits": page_1_hits}},
        status=200,
    )
    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 2250}, "hits": page_2_hits}},
        status=200,
    )
    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 2250}, "hits": page_3_hits}},
        status=200,
    )

    result = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )

    assert len(responses.calls) == 3
    assert responses.calls[0].request.params["frm"] == "0"
    assert responses.calls[0].request.params["size"] == "1000"
    assert responses.calls[0].request.params["date_received_min"] == "2026-10-29"
    assert responses.calls[0].request.params["date_received_max"] == "2026-11-28"
    assert responses.calls[0].request.params["product"] == TARGET_PRODUCT
    assert responses.calls[1].request.params["frm"] == "1000"
    assert responses.calls[2].request.params["frm"] == "2000"

    assert result["status"] == "SUCCESS"
    assert result["pages_fetched"] == 3
    assert result["records_fetched"] == 2250
    assert result["watermark_advanced"] is True
    assert result["product"] == TARGET_PRODUCT
    assert result["request_params"]["product"] == TARGET_PRODUCT
    assert load_watermark(watermark_path)["last_successful_date"] == "2026-11-28"

    run_id = result["run_id"]
    for page_num in (1, 2, 3):
        key = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={run_id}/response_page_{page_num}.json"
        assert (TEST_BUCKET, key) in fake_s3.objects

    meta_key = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={run_id}/run_metadata.json"
    assert (TEST_BUCKET, meta_key) in fake_s3.objects

    log_lines = run_log_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(log_lines) == 1
    logged_dict = json.loads(log_lines[0])
    assert logged_dict["status"] == "SUCCESS"
    assert logged_dict["request_params"]["product"] == TARGET_PRODUCT


@responses.activate
def test_sub_window_splitting_when_hits_exceed_10000(tmp_path: Path):
    """Splits a multi-day range into day-by-day sub-windows if total_hits > 10000 to avoid deep pagination limit."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 1)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    # Initial probe for 2-day window (2026-10-31 to 2026-11-01) reports 15,000 hits (> 10,000 limit)
    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 15000}, "hits": [_make_hit(1)]}},
        status=200,
    )

    # Sub-window day 1 (2026-10-31): reports 7,000 hits (well under limit), 1 page of 10 hits
    day1_hits = [_make_hit(i) for i in range(10)]
    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 10}, "hits": day1_hits}},
        status=200,
    )

    # Sub-window day 2 (2026-11-01): reports 8,000 hits, 1 page of 10 hits
    day2_hits = [_make_hit(100 + i) for i in range(10)]
    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 10}, "hits": day2_hits}},
        status=200,
    )

    result = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 1),
        ingest_date="2026-11-01",
    )

    # Check that calls were made for the probe + day 1 + day 2
    assert len(responses.calls) == 3
    # Call 0 was the full window probe
    assert responses.calls[0].request.params["date_received_min"] == "2026-10-31"
    assert responses.calls[0].request.params["date_received_max"] == "2026-11-01"
    # Call 1 was day 1
    assert responses.calls[1].request.params["date_received_min"] == "2026-10-31"
    assert responses.calls[1].request.params["date_received_max"] == "2026-10-31"
    # Call 2 was day 2
    assert responses.calls[2].request.params["date_received_min"] == "2026-11-01"
    assert responses.calls[2].request.params["date_received_max"] == "2026-11-01"

    assert result["status"] == "SUCCESS"
    assert result["records_fetched"] == 20
    assert result["pages_fetched"] == 2
    assert result["watermark_advanced"] is True


@responses.activate
def test_http_503_bounded_retries_without_advancing_watermark(tmp_path: Path):
    """(c1) HTTP 503 retries up to MAX_RETRIES, marks FAILED, and keeps watermark unchanged."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 3)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    for _ in range(MAX_RETRIES):
        responses.add(responses.GET, TEST_API_URL, json={"error": "unavailable"}, status=503)

    result = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )

    assert len(responses.calls) == MAX_RETRIES
    assert result["status"] == "FAILED"
    assert result["watermark_advanced"] is False
    assert load_watermark(watermark_path)["last_successful_date"] == "2026-11-01"

    logged = json.loads(run_log_path.read_text(encoding="utf-8").strip())
    assert logged["status"] == "FAILED"
    assert logged["watermark_advanced"] is False


@responses.activate
def test_timeout_bounded_retries_without_advancing_watermark(tmp_path: Path):
    """(c2) Timeout retries up to MAX_RETRIES, marks FAILED, and keeps watermark unchanged."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 3)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    for _ in range(MAX_RETRIES):
        responses.add(
            responses.GET,
            TEST_API_URL,
            body=requests.exceptions.Timeout("Read timed out"),
        )

    result = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )

    assert len(responses.calls) == MAX_RETRIES
    assert result["status"] == "FAILED"
    assert result["watermark_advanced"] is False
    assert load_watermark(watermark_path)["last_successful_date"] == "2026-11-01"


@responses.activate
def test_empty_200_response_advances_watermark(tmp_path: Path):
    """(d) Empty 200 OK response yields SUCCESS_EMPTY and advances watermark."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 3)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    responses.add(
        responses.GET,
        TEST_API_URL,
        json={"hits": {"total": {"value": 0}, "hits": []}},
        status=200,
    )

    result = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )

    assert len(responses.calls) == 1
    assert result["status"] == "SUCCESS_EMPTY"
    assert result["records_fetched"] == 0
    assert result["watermark_advanced"] is True
    assert load_watermark(watermark_path)["last_successful_date"] == "2026-11-28"

    page_key = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={result['run_id']}/response_page_1.json"
    assert (TEST_BUCKET, page_key) in fake_s3.objects


@responses.activate
def test_repeated_runs_create_separate_run_id_folders(tmp_path: Path):
    """(e) Repeated runs on the same day create distinct run_id folders without overwriting."""
    watermark_path = _write_watermark(tmp_path / "watermark.json", "2026-11-01", 3)
    run_log_path = tmp_path / "ingestion_runs.jsonl"
    fake_s3 = FakeS3Client()

    for run_idx in range(2):
        responses.add(
            responses.GET,
            TEST_API_URL,
            json={"hits": {"total": {"value": 1}, "hits": [_make_hit(run_idx + 1)]}},
            status=200,
        )

    first = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )
    second = run_api_collection(
        watermark_path=watermark_path,
        run_log_path=run_log_path,
        s3_client=fake_s3,
        base_url=TEST_API_URL,
        bucket=TEST_BUCKET,
        backoff_seconds=0,
        reference_date=date(2026, 11, 28),
        ingest_date="2026-11-28",
    )

    assert first["run_id"] != second["run_id"]
    key_1 = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={first['run_id']}/response_page_1.json"
    key_2 = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={second['run_id']}/response_page_1.json"

    assert (TEST_BUCKET, key_1) in fake_s3.objects
    assert (TEST_BUCKET, key_2) in fake_s3.objects
    assert fake_s3.write_counts[(TEST_BUCKET, key_1)] == 1
    assert fake_s3.write_counts[(TEST_BUCKET, key_2)] == 1

    log_lines = run_log_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(log_lines) == 2


@responses.activate
def test_historical_loader_sample_only_from_api(tmp_path: Path):
    """Historical loader --sample-only fetches sample directly from CFPB API across pages and saves sample_manifest.json."""
    manifest_path = tmp_path / "sample_manifest.json"
    fake_s3 = FakeS3Client()

    # Mock 5 pages of 1,000 hits = 5,000 hits with Checking or savings account included
    for page_idx in range(5):
        hits = [
            _make_hit(
                page_idx * 1000 + i,
                product=TARGET_PRODUCT if i % 2 == 0 else "Credit card",
            )
            for i in range(1000)
        ]
        responses.add(
            responses.GET,
            TEST_API_URL,
            json={"hits": {"total": {"value": 5000}, "hits": hits}},
            status=200,
        )

    manifest = run_historical_load(
        sample_only=True,
        sample_size=5000,
        ingest_date="2026-11-28",
        api_base_url=TEST_API_URL,
        manifest_path=manifest_path,
        bucket=TEST_BUCKET,
        s3_client=fake_s3,
    )

    assert len(responses.calls) == 5
    assert manifest["total_raw_record_count"] == 5000
    assert manifest["domain_record_count"] >= 2500
    assert manifest["source_url"] == TEST_API_URL
    assert manifest_path.name == "sample_manifest.json"
    assert manifest_path.exists()

    sample_bytes = fake_s3.objects[(TEST_BUCKET, "raw/cfpb/sample/complaints_sample.csv")]
    rows = list(csv.DictReader(io.StringIO(sample_bytes.decode("utf-8"))))
    assert len(rows) == 5000
    assert "Date received" in rows[0]
    assert "Complaint ID" in rows[0]
    assert any(row["Product"] == TARGET_PRODUCT for row in rows)


def test_historical_loader_sample_only_from_local_zip(tmp_path: Path):
    """Historical loader --sample-only with local_zip extracts from zip without downloading."""
    zip_path = tmp_path / "complaints.csv.zip"
    manifest_path = tmp_path / "sample_manifest.json"
    fake_s3 = FakeS3Client()

    csv_buf = io.StringIO()
    writer = csv.writer(csv_buf)
    writer.writerow(["Complaint ID", "Product", "Company"])
    for i in range(1, 16):
        product = TARGET_PRODUCT if i % 2 == 0 else "Credit card"
        writer.writerow([str(i), product, "Example Bank"])

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("complaints.csv", csv_buf.getvalue())

    manifest = run_historical_load(
        sample_only=True,
        sample_size=10,
        ingest_date="2026-11-28",
        local_zip=zip_path,
        manifest_path=manifest_path,
        bucket=TEST_BUCKET,
        s3_client=fake_s3,
    )

    assert manifest["total_raw_record_count"] == 10
    assert manifest["domain_record_count"] >= 5
    sample_bytes = fake_s3.objects[(TEST_BUCKET, "raw/cfpb/sample/complaints_sample.csv")]
    rows = list(csv.DictReader(io.StringIO(sample_bytes.decode("utf-8"))))
    assert len(rows) == 10
    assert manifest_path.exists()
