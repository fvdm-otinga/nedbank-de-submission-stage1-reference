# Nedbank DE Hackathon 2026 — Stage 1 Reference Submission

This is a **reference submission** used to test the Nedbank DE marking
service end-to-end. It is **not** an entry to the competition. It is owned
by Otinga.io and exists purely as a fixture so that the scoring pipeline
can be exercised against a known-good repository that produces real,
non-zero answer-key matches.

## What this submission does

The pipeline performs a basic batch ETL of the Stage 1 dataset:

1. **Bronze:** ingest `customers.csv`, `accounts.csv`, `transactions.jsonl`
   from `/data/input/`.
2. **Silver:** light cleaning (whitespace strip, type coercion).
3. **Gold:** write three Delta Lake tables into `/data/output/gold/`:
   - `fact_transactions` (joins txns -> accounts -> customers; carries
     `transaction_type`, `amount`, `province`).
   - `dim_accounts` (one row per `account_id`, with `customer_id`).
   - `dim_customers` (one row per `customer_id`, with `province`).

It also emits `/data/output/answers.json` and `/data/output/metrics.json`
for human inspection. The canonical scoring harness, however, reads the
Delta tables directly with DuckDB `delta_scan()` (see
`01-challenge-design/de-track/scoring/validate.py`).

## Mount contract

The scoring service runs the container with these bind mounts:

| Mount path     | Mode | Used for                                        |
|----------------|------|--------------------------------------------------|
| `/data/input`  | ro   | input CSVs and JSONL                             |
| `/data/output` | rw   | Gold Delta tables + `answers.json`               |
| `/data/config` | ro   | participant config (unused at Stage 1)           |
| `/data/stream` | ro   | Stage 3 streaming batches (unused at Stage 1)    |

The container runs under `--network=none --read-only` with
`/data/output` as the only writable bind. No network calls are
performed.

## Base image dependency

This Dockerfile starts from the private base image
**`nedbank-de-challenge/base:1.0`**. The scoring service builds and runs
participant containers with `--network=none`, so all Python and JVM
dependencies (pandas, duckdb, deltalake, pyarrow, pyspark, delta-spark
+ pre-resolved Maven jars) must already be present in the base image.
The orchestrator builds the base image automatically before any
submission is dispatched (see
`02-platform/scoring-service/scripts/e2e/build_base_image.sh`).

For local development you can build the base image manually:

```bash
bash 02-platform/scoring-service/scripts/e2e/build_base_image.sh
```

## Build and run locally

```bash
# Build (target: under 90 seconds on a warm cache)
# Requires nedbank-de-challenge/base:1.0 to already be present.
docker build -t nedbank-stage1-reference .

# Run (mount the public Stage 1 dataset)
docker run --rm \
  --network=none \
  --read-only \
  --tmpfs /tmp:rw,size=256m \
  -v "$(pwd)/../../generated/stage1:/data/input:ro" \
  -v "$(pwd)/output:/data/output:rw" \
  -v "$(pwd)/config:/data/config:ro" \
  nedbank-stage1-reference
```

Output:
- `output/gold/fact_transactions/` (Delta table)
- `output/gold/dim_accounts/` (Delta table)
- `output/gold/dim_customers/` (Delta table)
- `output/answers.json` (human-readable summary of c1/c2/c3 answers)
- `output/metrics.json` (row counts, wall time)

## Dependencies

Kept deliberately small for a fast Docker build:

- `pandas` — CSV/JSONL ingest and aggregation
- `pyyaml` — config file loading
- `deltalake` — Rust-based Delta Lake writer (small wheel, ~10 MB)
- `duckdb` — scratch SQL engine; matches what the harness uses

`deltalake` and `duckdb` are required because the canonical scoring
harness validates Gold layer outputs as **Delta tables**, not flat
files. Without them we cannot produce non-zero `c1..c7` scores. They
are pinned to versions that match the original `Dockerfile.base` for
the challenge.

## Disclaimer

This submission is intended for **fixture / regression testing** of
the Nedbank scoring service only. It is not optimised for production
data engineering practice and should not be used as a template for
real submissions to the hackathon. Real entries should follow the
participant pack in `01-challenge-design/de-track/packs/stage1/`.

## Licence

MIT — see `LICENSE`.
