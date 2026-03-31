#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
#  run-local.sh
#  Run the ETL pipeline in LOCAL Spark mode (no Docker required).
#  Uses Derby as the Hive metastore (embedded, no Hive service needed).
#  Ideal for quick development & testing on a laptop.
#
#  Prerequisites:
#    - Python 3.9+ with pip
#    - Java 11+ (JAVA_HOME set)
#    - SPARK_HOME set (or spark-submit on PATH)
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_DIR"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
log()  { echo -e "${GREEN}[local]${NC} $*"; }
warn() { echo -e "${YELLOW}[local]${NC} $*"; }
err()  { echo -e "${RED}[local]${NC} $*" >&2; }

NUM_ACCOUNTS="${1:-50000}"   # smaller default for local mode

# ── Detect spark-submit ───────────────────────────────────────────────────────
if [[ -n "${SPARK_HOME:-}" ]]; then
  SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
elif command -v spark-submit &>/dev/null; then
  SPARK_SUBMIT="spark-submit"
else
  err "spark-submit not found. Set SPARK_HOME or add spark-submit to PATH."
  exit 1
fi

# ── Python deps ───────────────────────────────────────────────────────────────
log "Installing Python dependencies ..."
pip install faker --quiet 2>/dev/null || warn "pip install failed (faker optional)"

# ── Local Hive config ─────────────────────────────────────────────────────────
LOCAL_WAREHOUSE="$PROJECT_DIR/data/warehouse"
mkdir -p "$LOCAL_WAREHOUSE"

export HIVE_WAREHOUSE_DIR="$LOCAL_WAREHOUSE"
export HIVE_METASTORE_URI=""          # use embedded Derby
export ETL_RAW_DATA_DIR="$PROJECT_DIR/data/raw"
export ETL_NUM_ACCOUNTS="$NUM_ACCOUNTS"

# ── Generate data ─────────────────────────────────────────────────────────────
log "Generating $NUM_ACCOUNTS synthetic accounts ..."
python src/generate_data.py

# ── Submit Spark job (local mode) ─────────────────────────────────────────────
log "Submitting Spark job in local mode ..."
"$SPARK_SUBMIT" \
  --master "local[*]" \
  --conf spark.sql.catalogImplementation=in-memory \
  --conf "spark.sql.warehouse.dir=$LOCAL_WAREHOUSE" \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.driver.memory=2g \
  --conf spark.sql.shuffle.partitions=4 \
  src/pipeline_local.py

log "Done. Warehouse at: $LOCAL_WAREHOUSE"
