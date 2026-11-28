# Public Banking Complaints Data Platform

**Domain:** Option 2 — Checking and savings accounts  
**Data Source:** Consumer Financial Protection Bureau (CFPB) Consumer Complaint Database

## Project Structure

- `config/` — Pipeline configuration and incremental ingestion watermark (`watermark.json`)
- `ingestion/` — Role 1: Data acquisition & raw MinIO storage (`historical_loader.py`, `api_collector.py`, `scheduler.py`)
- `processing/` — Data cleaning, transformation, and domain filtering
- `database/` — MongoDB schemas, loaders, and indexes
- `analytics/` — Analytical queries and aggregations
- `dashboard/` — Visualization & reporting UI
- `docs/` — Manifests (`docs/manifests/`) and ingestion run logs (`docs/run_logs/`)
- `tests/` — Automated unit and integration tests

## MinIO Raw Zone Layout (`cfpb-raw`)

- Historical full load: `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip`, `complaints.csv`, `manifest.json`
- Sample load: `raw/cfpb/sample/complaints_sample.csv`, `manifest.json`
- Incremental API pages: `raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<run_id>/response_page_<page>.json`, `run_metadata.json`

## Teammate Quickstart

### 1. Clone the repository

```bash
git clone https://github.com/Nanashamas/big-data-project.git
cd big-data-project
```

### 2. Configure environment variables

Copy `.env.example` to `.env`:

- **PowerShell (Windows):**
  ```powershell
  Copy-Item .env.example .env
  ```
- **Bash (macOS/Linux):**
  ```bash
  cp .env.example .env
  ```

### 3. Start base infrastructure services

```bash
docker compose up -d
```

This starts:
- **MinIO S3 API:** `http://localhost:9000`
- **MinIO Web Console:** `http://localhost:9001` (default credentials: `minioadmin` / `minioadmin`)
- **MongoDB:** `mongodb://localhost:27017`

> *Note: The `cfpb-raw` bucket is created automatically on-demand by the ingestion scripts via boto3 if it does not already exist.*

### 4. Install Python dependencies (Role 1)

```bash
pip install -r ingestion/requirements.txt
```

### 5. Run Role 1 ingestion scripts

- **Historical loader (5,000-row sample including `"Checking or savings account"` records):**
  ```bash
  python ingestion/historical_loader.py --sample-only
  ```
- **Historical loader (full CFPB archive):**
  ```bash
  python ingestion/historical_loader.py
  ```
- **Incremental API collector (uses `config/watermark.json` minus `overlap_days` up to today):**
  ```bash
  python ingestion/api_collector.py
  ```
- **Incremental API collector with explicit date overrides:**
  ```bash
  python ingestion/api_collector.py --start-date 2026-11-01 --end-date 2026-11-10
  ```
- **Scheduler (run once immediately or run every 24 hours):**
  ```bash
  python ingestion/scheduler.py --run-now
  python ingestion/scheduler.py
  ```

### 6. Run unit tests

```bash
pytest tests/test_ingestion.py -v
```
