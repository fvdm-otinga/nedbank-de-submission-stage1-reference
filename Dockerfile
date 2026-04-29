# Reference submission for Nedbank DE Hackathon 2026 — Stage 1
#
# 4-mount contract enforced by the scoring service:
#   /data/input   ro  — challenge datasets (customers.csv, accounts.csv, transactions.jsonl)
#   /data/output  rw  — only writable mount; pipeline writes Delta tables here
#   /data/config  ro  — participant config files
#   /data/stream  ro  — Stage 3 streaming batches (unused for Stage 1)
#
# Container runs under: --network=none --read-only
FROM python:3.11-slim-bookworm

WORKDIR /app

# Install minimal runtime dependencies. deltalake (rust-based wheel) and
# duckdb are required because the canonical scoring harness reads Gold
# layer outputs as Delta tables via DuckDB delta_scan(). Both wheels are
# small (~10 MB each) and install in a few seconds.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-create writable subdirectories under /data/output. Because the
# container runs --read-only, we cannot mkdir these at runtime on any
# read-only path; /data/output is the only writable mount.
COPY pipeline/ pipeline/
COPY config/ config/

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Lesson learned from BUG-E2E-015: use module form, not file path.
CMD ["python", "-m", "pipeline.run_all"]
