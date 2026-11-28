"""Historical bulk loader and sample collector for the CFPB Consumer Complaint Database."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import sys
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import requests
from botocore.client import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CFPB_ZIP_URL = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
DEFAULT_CFPB_API_BASE_URL = (
    "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
)
DEFAULT_MANIFEST_PATH = ROOT_DIR / "docs" / "manifests" / "historical_manifest.json"
DEFAULT_SAMPLE_MANIFEST_PATH = ROOT_DIR / "docs" / "manifests" / "sample_manifest.json"
DEFAULT_SAMPLE_SIZE = 5000
TARGET_PRODUCT = "Checking or savings account"
DOWNLOAD_CHUNK_SIZE = 1024 * 1024
REQUEST_TIMEOUT = 120

# Canonical CSV header columns for CFPB complaints dataset
CFPB_CSV_COLUMNS = [
    "Date received",
    "Product",
    "Sub-product",
    "Issue",
    "Sub-issue",
    "Consumer complaint narrative",
    "Company public response",
    "Company",
    "State",
    "ZIP code",
    "Tags",
    "Consumer consent provided?",
    "Submitted via",
    "Date sent to company",
    "Company response to consumer",
    "Timely response?",
    "Consumer disputed?",
    "Complaint ID",
]

# Cap csv field size limit safely for 64-bit Windows where C long is 32-bit.
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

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


def download_zip(
    url: str,
    dest_path: Path,
    timeout: int = REQUEST_TIMEOUT,
    session: requests.Session | None = None,
) -> tuple[int, str]:
    """Stream-download a ZIP file and return (file_size_bytes, sha256_checksum)."""
    http = session or requests.Session()
    sha256 = hashlib.sha256()
    total_bytes = 0

    with http.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        with open(dest_path, "wb") as out_file:
            for chunk in response.iter_content(chunk_size=DOWNLOAD_CHUNK_SIZE):
                if not chunk:
                    continue
                out_file.write(chunk)
                sha256.update(chunk)
                total_bytes += len(chunk)

    return total_bytes, sha256.hexdigest()


def compute_file_digest_and_size(file_path: Path) -> tuple[int, str]:
    """Compute file byte size and SHA-256 hex digest for an existing file."""
    sha256 = hashlib.sha256()
    total_bytes = 0
    with open(file_path, "rb") as fh:
        while True:
            chunk = fh.read(DOWNLOAD_CHUNK_SIZE)
            if not chunk:
                break
            sha256.update(chunk)
            total_bytes += len(chunk)
    return total_bytes, sha256.hexdigest()


def find_csv_member(zf: zipfile.ZipFile) -> str:
    """Locate complaints.csv (or the first CSV entry) inside a ZIP archive."""
    names = zf.namelist()
    for name in names:
        if Path(name).name.lower() == "complaints.csv":
            return name
    for name in names:
        if name.lower().endswith(".csv") and not name.endswith("/"):
            return name
    raise ValueError("No CSV file found inside downloaded ZIP archive.")


def count_csv_records(csv_path: Path) -> int:
    """Count logical CSV data rows (excluding header), supporting multi-line fields."""
    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header is None:
            return 0
        return sum(1 for _ in reader)


def extract_sample_csv(
    zip_path: Path,
    sample_csv_path: Path,
    sample_size: int = DEFAULT_SAMPLE_SIZE,
    target_product: str = TARGET_PRODUCT,
) -> tuple[int, int]:
    """Extract a balanced sample CSV guaranteeing Checking or savings account rows from a local ZIP."""
    if sample_size <= 0:
        raise ValueError("sample_size must be positive.")

    domain_quota = max(1, sample_size // 2)
    other_quota = sample_size - domain_quota
    target_lower = target_product.strip().lower()

    domain_rows: list[list[str]] = []
    other_rows: list[list[str]] = []
    header: list[str] | None = None

    with zipfile.ZipFile(zip_path, "r") as zf:
        member = find_csv_member(zf)
        with zf.open(member, "r") as raw_member:
            text_stream = io.TextIOWrapper(
                raw_member, encoding="utf-8", errors="replace", newline=""
            )
            reader = csv.reader(text_stream)
            header = next(reader, None)
            if header is None:
                raise ValueError("CSV inside ZIP is empty; missing header row.")

            product_idx = next(
                (i for i, col in enumerate(header) if col.strip().lower() == "product"),
                None,
            )

            for row in reader:
                is_domain = (
                    product_idx is not None
                    and len(row) > product_idx
                    and row[product_idx].strip().lower() == target_lower
                )
                if is_domain:
                    if len(domain_rows) < domain_quota or len(domain_rows) + len(other_rows) < sample_size:
                        if len(domain_rows) < sample_size:
                            domain_rows.append(row)
                elif len(other_rows) < other_quota or len(domain_rows) + len(other_rows) < sample_size:
                    if len(other_rows) < sample_size:
                        other_rows.append(row)

                if len(domain_rows) >= domain_quota and len(other_rows) >= other_quota:
                    break

    selected_domain = domain_rows[:domain_quota]
    remaining_slots = sample_size - len(selected_domain)
    selected_other = other_rows[:remaining_slots]
    remaining_slots -= len(selected_other)
    if remaining_slots > 0:
        selected_domain.extend(domain_rows[domain_quota : domain_quota + remaining_slots])

    combined = selected_domain + selected_other
    sample_csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(sample_csv_path, "w", encoding="utf-8", newline="") as out_fh:
        writer = csv.writer(out_fh)
        writer.writerow(header)
        writer.writerows(combined)

    return len(combined), len(selected_domain)


def map_api_hit_to_csv_row(hit: dict[str, Any]) -> dict[str, Any]:
    """Map a CFPB Search API hit _source document to canonical CSV column names."""
    src = hit.get("_source", hit)

    def clean_val(val: Any) -> str:
        if val is None:
            return ""
        return str(val)

    # Format ISO datetime if present to match complaints.csv format (or preserve date)
    date_received = clean_val(src.get("date_received"))
    if "T" in date_received:
        date_received = date_received.split("T")[0]

    date_sent = clean_val(src.get("date_sent_to_company"))
    if "T" in date_sent:
        date_sent = date_sent.split("T")[0]

    tags = src.get("tags")
    if isinstance(tags, list):
        tags_str = ", ".join(clean_val(t) for t in tags)
    else:
        tags_str = clean_val(tags)

    return {
        "Date received": date_received,
        "Product": clean_val(src.get("product")),
        "Sub-product": clean_val(src.get("sub_product")),
        "Issue": clean_val(src.get("issue")),
        "Sub-issue": clean_val(src.get("sub_issue")),
        "Consumer complaint narrative": clean_val(
            src.get("complaint_what_happened") or src.get("consumer_complaint_narrative")
        ),
        "Company public response": clean_val(src.get("company_public_response")),
        "Company": clean_val(src.get("company")),
        "State": clean_val(src.get("state")),
        "ZIP code": clean_val(src.get("zip_code")),
        "Tags": tags_str,
        "Consumer consent provided?": clean_val(
            src.get("consumer_consent_provided") or src.get("consent_provided")
        ),
        "Submitted via": clean_val(src.get("submitted_via")),
        "Date sent to company": date_sent,
        "Company response to consumer": clean_val(src.get("company_response")),
        "Timely response?": clean_val(src.get("timely")),
        "Consumer disputed?": clean_val(src.get("consumer_disputed")),
        "Complaint ID": clean_val(src.get("complaint_id") or hit.get("_id")),
    }


def fetch_sample_from_api(
    base_url: str = DEFAULT_CFPB_API_BASE_URL,
    sample_size: int = DEFAULT_SAMPLE_SIZE,
    page_size: int = 1000,
    session: requests.Session | None = None,
    target_product: str = TARGET_PRODUCT,
) -> list[dict[str, Any]]:
    """Fetch sample rows directly from the CFPB Search API across pages ensuring target domain records."""
    http = session or requests.Session()
    collected_rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    total_pages = max(1, (sample_size + page_size - 1) // page_size)

    # 1. Fetch pages from the API
    for page in range(total_pages):
        frm = page * page_size
        params = {
            "size": page_size,
            "frm": frm,
        }
        resp = http.get(base_url, params=params, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()

        hits_obj = data.get("hits", {})
        hits = hits_obj if isinstance(hits_obj, list) else hits_obj.get("hits", [])

        if not hits:
            break

        for hit in hits:
            row = map_api_hit_to_csv_row(hit)
            cid = row["Complaint ID"]
            if cid and cid in seen_ids:
                continue
            if cid:
                seen_ids.add(cid)
            collected_rows.append(row)
            if len(collected_rows) >= sample_size:
                break

        if len(collected_rows) >= sample_size:
            break

    # 2. Check if target_product records are present
    target_lower = target_product.strip().lower()
    has_target = any(r["Product"].strip().lower() == target_lower for r in collected_rows)

    if not has_target:
        # Explicitly query target_product records from the API to guarantee inclusion
        logger.info("Fetching domain records for '%s' to guarantee inclusion in sample", target_product)
        params = {
            "product": target_product,
            "size": min(page_size, sample_size // 2 or 100),
            "frm": 0,
        }
        resp = http.get(base_url, params=params, timeout=REQUEST_TIMEOUT)
        if resp.status_code == 200:
            target_data = resp.json()
            t_hits_obj = target_data.get("hits", {})
            t_hits = t_hits_obj if isinstance(t_hits_obj, list) else t_hits_obj.get("hits", [])
            domain_rows = []
            for hit in t_hits:
                row = map_api_hit_to_csv_row(hit)
                cid = row["Complaint ID"]
                if cid and cid in seen_ids:
                    continue
                if cid:
                    seen_ids.add(cid)
                domain_rows.append(row)

            if domain_rows:
                # Replace trailing entries or prepend to guarantee domain presence
                replace_count = min(len(domain_rows), len(collected_rows))
                collected_rows = domain_rows + collected_rows[:-replace_count]

    return collected_rows[:sample_size]


def save_manifest(
    manifest: dict[str, Any],
    s3_client: Any,
    bucket: str,
    s3_key: str,
    local_manifest_path: Path,
) -> None:
    """Persist provenance manifest JSON to both MinIO and local docs/manifests."""
    payload = json.dumps(manifest, indent=2)
    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=payload.encode("utf-8"),
        ContentType="application/json",
    )
    local_manifest_path.parent.mkdir(parents=True, exist_ok=True)
    local_manifest_path.write_text(payload + "\n", encoding="utf-8")


def run_historical_load(
    sample_only: bool = False,
    sample_size: int = DEFAULT_SAMPLE_SIZE,
    ingest_date: str | None = None,
    source_url: str = DEFAULT_CFPB_ZIP_URL,
    local_zip: Path | None = None,
    manifest_path: Path | None = None,
    bucket: str | None = None,
    s3_client: Any = None,
    session: requests.Session | None = None,
    api_base_url: str | None = None,
) -> dict[str, Any]:
    """Download CFPB complaints ZIP or fetch sample from API, upload to MinIO, and save manifest."""
    load_dotenv(ROOT_DIR / ".env")
    target_bucket = bucket or os.getenv("MINIO_BUCKET", "cfpb-raw")
    api_url = (
        api_base_url
        or os.getenv("CFPB_API_BASE_URL", DEFAULT_CFPB_API_BASE_URL)
    )
    now_utc = datetime.now(timezone.utc)
    ingest_date_str = ingest_date or now_utc.date().isoformat()

    client = s3_client or create_s3_client()
    ensure_bucket_exists(client, target_bucket)

    effective_manifest_path = manifest_path or (
        DEFAULT_SAMPLE_MANIFEST_PATH if sample_only else DEFAULT_MANIFEST_PATH
    )

    with tempfile.TemporaryDirectory() as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)

        # ----------------- SAMPLE-ONLY MODE -----------------
        if sample_only:
            sample_csv_path = tmp_dir / "complaints_sample.csv"

            if local_zip is not None:
                # If a local ZIP was explicitly supplied (e.g. in legacy tests), extract from it
                logger.info("Extracting sample from local zip archive: %s", local_zip)
                zip_path = Path(local_zip)
                file_size_bytes, sha256_checksum = compute_file_digest_and_size(zip_path)
                effective_source = str(zip_path)
                sampled_count, domain_count = extract_sample_csv(
                    zip_path, sample_csv_path, sample_size=sample_size
                )
            else:
                # Direct API sample retrieval (avoids downloading huge CSV ZIP)
                logger.info(
                    "Fetching %d sample rows from CFPB API (%s)", sample_size, api_url
                )
                effective_source = api_url
                rows = fetch_sample_from_api(
                    base_url=api_url,
                    sample_size=sample_size,
                    session=session,
                    target_product=TARGET_PRODUCT,
                )
                sampled_count = len(rows)
                target_lower = TARGET_PRODUCT.strip().lower()
                domain_count = sum(
                    1 for r in rows if r["Product"].strip().lower() == target_lower
                )

                sample_csv_path.parent.mkdir(parents=True, exist_ok=True)
                with open(sample_csv_path, "w", encoding="utf-8", newline="") as out_fh:
                    writer = csv.DictWriter(out_fh, fieldnames=CFPB_CSV_COLUMNS)
                    writer.writeheader()
                    writer.writerows(rows)

                file_size_bytes, sha256_checksum = compute_file_digest_and_size(
                    sample_csv_path
                )

            sample_s3_key = "raw/cfpb/sample/complaints_sample.csv"
            manifest_s3_key = "raw/cfpb/sample/manifest.json"
            client.upload_file(str(sample_csv_path), target_bucket, sample_s3_key)

            manifest: dict[str, Any] = {
                "source_url": effective_source,
                "ingest_timestamp_utc": now_utc.isoformat(),
                "ingest_date": ingest_date_str,
                "mode": "sample_only",
                "file_size_bytes": file_size_bytes,
                "sha256_checksum": sha256_checksum,
                "total_raw_record_count": sampled_count,
                "domain_record_count": domain_count,
                "target_product": TARGET_PRODUCT,
                "sample_s3_key": sample_s3_key,
            }
            save_manifest(
                manifest, client, target_bucket, manifest_s3_key, effective_manifest_path
            )
            logger.info(
                "Uploaded %d sample rows (%d '%s') to s3://%s/%s",
                sampled_count,
                domain_count,
                TARGET_PRODUCT,
                target_bucket,
                sample_s3_key,
            )
            return manifest

        # ----------------- FULL BULK LOAD MODE -----------------
        if local_zip is not None:
            zip_path = Path(local_zip)
            file_size_bytes, sha256_checksum = compute_file_digest_and_size(zip_path)
            effective_source = str(zip_path)
        else:
            zip_path = tmp_dir / "complaints.csv.zip"
            logger.info("Downloading full CFPB archive from %s", source_url)
            file_size_bytes, sha256_checksum = download_zip(
                source_url, zip_path, session=session
            )
            effective_source = source_url

        prefix = f"raw/cfpb/full_load/ingest_date={ingest_date_str}"
        zip_s3_key = f"{prefix}/complaints.csv.zip"
        csv_s3_key = f"{prefix}/complaints.csv"
        manifest_s3_key = f"{prefix}/manifest.json"

        client.upload_file(str(zip_path), target_bucket, zip_s3_key)

        extracted_csv_path = tmp_dir / "complaints.csv"
        with zipfile.ZipFile(zip_path, "r") as zf:
            member = find_csv_member(zf)
            with zf.open(member, "r") as src_fh, open(extracted_csv_path, "wb") as dst_fh:
                while True:
                    chunk = src_fh.read(DOWNLOAD_CHUNK_SIZE)
                    if not chunk:
                        break
                    dst_fh.write(chunk)

        total_records = count_csv_records(extracted_csv_path)
        client.upload_file(str(extracted_csv_path), target_bucket, csv_s3_key)

        manifest = {
            "source_url": effective_source,
            "ingest_timestamp_utc": now_utc.isoformat(),
            "ingest_date": ingest_date_str,
            "mode": "full",
            "file_size_bytes": file_size_bytes,
            "sha256_checksum": sha256_checksum,
            "total_raw_record_count": total_records,
            "zip_s3_key": zip_s3_key,
            "csv_s3_key": csv_s3_key,
        }
        save_manifest(
            manifest, client, target_bucket, manifest_s3_key, effective_manifest_path
        )
        logger.info(
            "Full load complete: %d records uploaded to s3://%s/%s",
            total_records,
            target_bucket,
            csv_s3_key,
        )
        return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for historical_loader."""
    parser = argparse.ArgumentParser(
        description="Download CFPB full historical complaints ZIP or fetch sample via Search API and store raw artifacts in MinIO."
    )
    parser.add_argument(
        "--sample-only",
        action="store_true",
        help="Extract a 5,000-row sample (including Checking or savings account records) directly via Search API to raw/cfpb/sample/complaints_sample.csv.",
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        default=DEFAULT_SAMPLE_SIZE,
        help=f"Number of rows to extract in --sample-only mode (default: {DEFAULT_SAMPLE_SIZE}).",
    )
    parser.add_argument(
        "--ingest-date",
        type=str,
        default=None,
        help="Override ingest_date partition (YYYY-MM-DD). Defaults to current UTC date.",
    )
    parser.add_argument(
        "--url",
        type=str,
        default=DEFAULT_CFPB_ZIP_URL,
        help="Override source CFPB ZIP URL for full mode.",
    )
    parser.add_argument(
        "--api-url",
        type=str,
        default=None,
        help="Override CFPB API base URL for --sample-only mode.",
    )
    parser.add_argument(
        "--local-zip",
        type=Path,
        default=None,
        help="Optional local complaints.csv.zip path to skip downloading.",
    )
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=None,
        help="Local path for the provenance manifest JSON (defaults to docs/manifests/sample_manifest.json for sample or docs/manifests/historical_manifest.json for full).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for historical_loader."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args(argv)
    manifest = run_historical_load(
        sample_only=args.sample_only,
        sample_size=args.sample_size,
        ingest_date=args.ingest_date,
        source_url=args.url,
        api_base_url=args.api_url,
        local_zip=args.local_zip,
        manifest_path=args.manifest_path,
    )
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
