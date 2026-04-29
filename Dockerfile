# Reference submission for Nedbank DE Hackathon 2026 — Stage 1
#
# 4-mount contract enforced by the scoring service:
#   /data/input   ro  — challenge datasets (customers.csv, accounts.csv, transactions.jsonl)
#   /data/output  rw  — only writable mount; pipeline writes Delta tables here
#   /data/config  ro  — participant config files
#   /data/stream  ro  — Stage 3 streaming batches (unused for Stage 1)
#
# Container is BUILT under --network=none and RUN under
# --network=none --read-only by the orchestrator. All Python deps
# (pandas, duckdb, deltalake, pyarrow, pyyaml) are pre-installed in the
# private base image nedbank-de-challenge/base:1.0 — see
# 02-platform/scoring-service/scripts/e2e/base_image/. We MUST NOT pip
# install or apt-get anything here; that would attempt network access
# during build and fail.
#
# NDSS-024 Fix-10.

FROM nedbank-de-challenge/base:1.0

LABEL submission="nedbank-de-submission-stage1-reference"
LABEL stage="1"

WORKDIR /app

COPY pipeline/ /app/pipeline/
COPY config/ /app/config/

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Module form (not file path) — see lessons learned in BUG-E2E-015.
CMD ["python", "-m", "pipeline.run_all"]
