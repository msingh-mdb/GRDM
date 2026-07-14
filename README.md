# GRDM — MongoDB Performance Test

Synthetic data loader and read benchmark for evaluating MongoDB performance against an Oracle `BBA_*` account schema. The project maps fixed-width Oracle `CHAR` fields into a single MongoDB collection, bulk-loads up to **70 million** documents, and runs a sustained `findOne` benchmark at **5,000 reads/second**.

## Overview

| Item | Detail |
|------|--------|
| **Primary read path** | `findOne({ _id: accountId, locationId: locationId })` |
| **Document count** | 70,000,000 (configurable) |
| **Account ID (`_id`)** | 18-digit zero-padded string |
| **Location ID** | 8-digit string (single constant value in phase 1) |
| **Database / collection** | `grdm.accounts` (defaults) |
| **Benchmark target** | 5,000 RPS for 5 minutes; reports p90/p95 latency |

## Project structure

```
GRDM/
├── load_data.py           # Parallel bulk loader for synthetic account documents
├── benchmark_read.py      # Read benchmark driver (secondaryPreferred)
├── sample-document.json   # Example document shape
├── requirements.txt       # Python dependencies
├── REQUIREMENTS.md        # Full requirements and schema specification
├── schema.docx            # Oracle source field catalog
└── schema_image.png       # Schema diagram
```

## Prerequisites

- **Python 3.10+**
- **MongoDB** — replica set recommended for benchmark (`secondaryPreferred` reads)
- Network access from the load/benchmark host to the cluster (ideally same region/VPC)

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export MONGODB_URI="mongodb://localhost:27017"
# Or for Atlas:
# export MONGODB_URI="mongodb+srv://user:pass@cluster.example.mongodb.net/"
```

## Document model

Each document represents one Oracle `BBA_*` account row. The `_id` field stores the 18-character `accountId`; `locationId` is a separate field not present in the Oracle catalog.

Key design choices:

- **Single collection** — all fields needed for the read path live in one document (no `$lookup`)
- **camelCase BSON keys** mapped from Oracle `BBA_*` names (e.g. `bbaDda`, `bbaAddDate`)
- **Dates** — `bbaAddDate` and `bbaModDate` are stored as BSON `Date` (ISO 8601 UTC), not strings
- **Fixed-width strings** — non-date fields are space-padded to match Oracle `CHAR(n)` widths

See [sample-document.json](sample-document.json) for a complete example.

## Loading data

`load_data.py` generates synthetic documents with unique `_id` values and inserts them in parallel using `insertMany`.

### Smoke test (local)

```bash
python load_data.py --count 10000 --drop
```

### Full 70M load

```bash
python load_data.py --count 70000000 --workers 8 --drop
```

### Common options

| Flag | Default | Description |
|------|---------|-------------|
| `--uri` | `$MONGODB_URI` or `mongodb://localhost:27017` | MongoDB connection URI |
| `--database` | `grdm` | Target database |
| `--collection` | `accounts` | Target collection |
| `--count` | `70000000` | Number of documents to insert |
| `--start-seq` | `0` | First sequence number (`_id` = zero-padded seq) |
| `--location-id` | `00123456` | 8-digit `locationId` on every document |
| `--workers` | `4` | Parallel loader processes |
| `--batch-size` | `5000` | Documents per `insertMany` call |
| `--write-concern` | `1` | Write concern (`1`, `majority`, etc.) |
| `--drop` | — | Drop the collection before loading |
| `--ordered` | — | Use ordered inserts (slower) |
| `--no-verify` | — | Skip post-load `countDocuments` check |

**Resume after partial load:** use `--start-seq` to continue from the next uninserted sequence without `--drop`.

**Duplicate key errors:** re-loading the same sequence range without `--drop` will cause `E11000` duplicate `_id` errors.

## Running the benchmark

`benchmark_read.py` issues random `findOne` queries at a target rate, warms up for 60 seconds (excluded from latency percentiles), then measures for 5 minutes.

### Default benchmark (5k RPS, 5 minutes)

```bash
python benchmark_read.py
```

### Quick local test

```bash
python benchmark_read.py --rps 100 --duration 30 --max-seq 10000 --workers 4 --warmup 5
```

### Common options

| Flag | Default | Description |
|------|---------|-------------|
| `--uri` | `$MONGODB_URI` | MongoDB connection URI |
| `--database` | `grdm` | Database name |
| `--collection` | `accounts` | Collection name |
| `--location-id` | `00123456` | `locationId` used in queries |
| `--max-seq` | `70000000` | Upper bound for random `_id` selection `[0, max-seq)` |
| `--rps` | `5000` | Target aggregate reads per second |
| `--duration` | `300` | Measured benchmark window (seconds) |
| `--warmup` | `60` | Warm-up period before measurement (seconds) |
| `--workers` | `8` | Parallel benchmark processes |
| `--read-concern` | `local` | Read concern level |
| `--projection` | `full` | `full` document or `minimal` (`_id`, `locationId` only) |
| `--max-error-rate` | `0.0001` | Fail if `(not_found + errors) / attempts` exceeds this (0.01%) |
| `--output-json` | `benchmark_results.json` | JSON results file path |
| `--seed` | — | RNG seed for reproducible key selection |

### Read configuration

The benchmark uses settings aligned with the requirements spec:

- **Read preference:** `secondaryPreferred` (3-member replica set)
- **Read concern:** `local`
- **Projection:** full document
- **Key selection:** uniform random over `[0, max-seq)`

Results are printed to stdout and written to `benchmark_results.json` by default, including:

- Achieved RPS vs. target
- Attempt / success / not-found / error counts
- Latency percentiles: p50, p90, p95, p99, min, max, mean

## Typical workflow

```mermaid
flowchart LR
    A[Setup venv + MONGODB_URI] --> B[load_data.py]
    B --> C[Verify count = 70M]
    C --> D[benchmark_read.py]
    D --> E[benchmark_results.json]
```

1. Provision a MongoDB cluster (replica set recommended).
2. Run `load_data.py` to populate `grdm.accounts`.
3. Deploy the benchmark client close to the cluster (e.g. EC2 in the same VPC/region).
4. Run `benchmark_read.py` and collect `benchmark_results.json`.

## Storage estimate

~650+ bytes of string payload per document × 70M documents ≈ **45+ GB** of data plus the `_id` index. Plan cluster storage accordingly.

## License

Not specified. Add a license file if this project will be distributed.
