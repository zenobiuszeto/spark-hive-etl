#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
#  run-pipeline.sh
#  Convenience script to run the full ETL pipeline via Docker Compose.
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# ── Colours ───────────────────────────────────────────────────────────────────
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
log()  { echo -e "${GREEN}[pipeline]${NC} $*"; }
warn() { echo -e "${YELLOW}[pipeline]${NC} $*"; }
err()  { echo -e "${RED}[pipeline]${NC} $*" >&2; }

cd "$PROJECT_DIR"

# ── Pre-flight checks ─────────────────────────────────────────────────────────
if ! command -v docker &>/dev/null; then
  err "Docker is not installed. Please install Docker Desktop."
  exit 1
fi

if ! docker compose version &>/dev/null; then
  err "Docker Compose plugin not found. Please update Docker."
  exit 1
fi

# ── Parse args ────────────────────────────────────────────────────────────────
NUM_ACCOUNTS="${1:-1000000}"
CLEAN=false
if [[ "${2:-}" == "--clean" ]]; then CLEAN=true; fi

log "Starting Spark + Hive ETL pipeline"
log "  Target accounts : $NUM_ACCOUNTS"
log "  Project dir     : $PROJECT_DIR"

# ── Optional: clean volumes ───────────────────────────────────────────────────
if [[ "$CLEAN" == "true" ]]; then
  warn "Cleaning Docker volumes (hive-warehouse, postgres-data) ..."
  docker compose down -v --remove-orphans 2>/dev/null || true
fi

# ── Start infrastructure ──────────────────────────────────────────────────────
log "Starting infrastructure (postgres, hive-metastore, hiveserver2, spark) ..."
docker compose up -d postgres hive-metastore hiveserver2 spark-master spark-worker

log "Waiting for Hive metastore to be healthy ..."
for i in $(seq 1 30); do
  if docker compose ps hive-metastore | grep -q "healthy"; then
    log "  ✓ Hive metastore is healthy"
    break
  fi
  if [[ $i -eq 30 ]]; then
    err "Hive metastore did not become healthy within 5 minutes."
    docker compose logs hive-metastore | tail -20
    exit 1
  fi
  echo -n "."
  sleep 10
done

log "Waiting for HiveServer2 to be healthy ..."
for i in $(seq 1 20); do
  if docker compose ps hiveserver2 | grep -q "healthy"; then
    log "  ✓ HiveServer2 is healthy"
    break
  fi
  if [[ $i -eq 20 ]]; then
    warn "HiveServer2 not yet healthy — continuing anyway (non-blocking)"
    break
  fi
  echo -n "."
  sleep 10
done

# ── Run ETL ───────────────────────────────────────────────────────────────────
log ""
log "Running ETL pipeline (etl-runner container) ..."
docker compose run --rm \
  -e ETL_NUM_ACCOUNTS="$NUM_ACCOUNTS" \
  etl-runner

# ── Show Spark UI hint ────────────────────────────────────────────────────────
log ""
log "Pipeline complete! Services still running:"
log "  Spark Master UI  → http://localhost:8080"
log "  Spark Worker UI  → http://localhost:8081"
log "  HiveServer2 JDBC → jdbc:hive2://localhost:10000"
log "  HiveServer2 UI   → http://localhost:10002"
log ""
log "Connect with beeline:"
log "  docker compose exec hiveserver2 beeline -u 'jdbc:hive2://localhost:10000'"
log ""
log "Run analytics queries:"
log "  docker compose exec hiveserver2 beeline -u 'jdbc:hive2://localhost:10000' -f /app/sql/analytics_queries.sql"
log ""
log "Stop all services:"
log "  docker compose down"
