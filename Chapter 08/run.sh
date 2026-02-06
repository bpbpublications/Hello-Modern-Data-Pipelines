#!/usr/bin/env bash
set -euo pipefail

# -------- paths and config --------
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
SPARK_LOG="$LOG_DIR/spark.out"
PROD_LOG="$LOG_DIR/producer.out"
CHK_DIR="$PROJECT_ROOT/checkpoint"
OUT_DIR="$PROJECT_ROOT/data/output"
VENV_DIR="$PROJECT_ROOT/.venv"

# matches your local Spark version
SPARK_KAFKA_PKG="org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2"

mkdir -p "$LOG_DIR" "$CHK_DIR" "$OUT_DIR"

# tiny helper to read values from config.json using Python
pycfg() { python3 - "$@" <<'PY'
import json,sys
cfg=json.load(open("./config/config.json"))
for k in sys.argv[1:]:
    print(cfg[k])
PY
}

# -------- dependency checks --------
need() { command -v "$1" >/dev/null 2>&1 || { echo "Missing dependency: $1"; exit 1; }; }

# -------- docker and kafka helpers --------
kafka_up() {
  echo "[+] Bringing up Kafka stack with Docker Compose"
  docker compose up -d
  echo "[+] Waiting for broker on localhost:9092"
  for i in {1..60}; do
    if nc -z localhost 9092 >/dev/null 2>&1; then
      echo "    Kafka TCP is reachable"
      break
    fi
    sleep 1
    if [[ $i -eq 60 ]]; then
      echo "Timed out waiting for Kafka to open 9092"
      exit 1
    fi
  done
  # small grace to let metadata settle
  sleep 2
}

# container name is set to "kafka" in the compose file
topic_exists() {
  docker exec -it kafka kafka-topics \
    --bootstrap-server localhost:9092 --list 2>/dev/null \
    | tr -d '\r' | grep -q "^${1}$"
}

ensure_topic() {
  local TOPIC="$1"
  local PARTS="${2:-3}"
  echo "[+] Ensuring topic '$TOPIC' exists"
  if topic_exists "$TOPIC"; then
    echo "    Topic exists"
  else
    docker exec -it kafka kafka-topics \
      --bootstrap-server localhost:9092 \
      --create --topic "$TOPIC" \
      --partitions "$PARTS" \
      --replication-factor 1 || true
    sleep 1
    docker exec -it kafka kafka-topics \
      --bootstrap-server localhost:9092 \
      --describe --topic "$TOPIC" || true
  fi
}

# -------- spark and producer --------
spark_start() {
  echo "[+] Starting Spark streaming job"
  nohup spark-submit \
    --packages "$SPARK_KAFKA_PKG" \
    "$PROJECT_ROOT/processing_code/spark_streaming.py" \
    > "$SPARK_LOG" 2>&1 &
  echo $! > "$LOG_DIR/spark.pid"
  echo "    Spark PID: $(cat "$LOG_DIR/spark.pid")"
  echo "    Spark logs: $SPARK_LOG"
}

producer_start() {
  local BOOTSTRAP TOPIC FILE DELAY
  BOOTSTRAP="$(pycfg kafka_bootstrap)"
  TOPIC="$(pycfg kafka_topic)"
  FILE="$PROJECT_ROOT/data/input/sample_data.jsonl"
  DELAY="0.5"

  echo "[+] Starting producer to '$TOPIC' at '$BOOTSTRAP'"
  nohup python3 "$PROJECT_ROOT/producer_code/producer.py" \
      --bootstrap "$BOOTSTRAP" \
      --topic "$TOPIC" \
      --file "$FILE" \
      --delay "$DELAY" > "$PROD_LOG" 2>&1 &
  echo $! > "$LOG_DIR/producer.pid"
  echo "    Producer PID: $(cat "$LOG_DIR/producer.pid")"
  echo "    Producer logs: $PROD_LOG"
}

spark_stop() {
  if [[ -f "$LOG_DIR/spark.pid" ]]; then
    local PID
    PID=$(cat "$LOG_DIR/spark.pid" || true)
    if [[ -n "${PID:-}" ]] && ps -p "$PID" >/dev/null 2>&1; then
      kill "$PID" 2>/dev/null || true
      sleep 1
      ps -p "$PID" >/dev/null 2>&1 && kill -9 "$PID" || true
    fi
    rm -f "$LOG_DIR/spark.pid"
  fi
}

producer_stop() {
  if [[ -f "$LOG_DIR/producer.pid" ]]; then
    local PID
    PID=$(cat "$LOG_DIR/producer.pid" || true)
    if [[ -n "${PID:-}" ]] && ps -p "$PID" >/devnull 2>&1; then
      kill "$PID" 2>/dev/null || true
      sleep 1
      ps -p "$PID" >/dev/null 2>&1 && kill -9 "$PID" || true
    fi
    rm -f "$LOG_DIR/producer.pid"
  fi
}

# -------- commands --------
start() {
  need docker
  need python3
  need spark-submit
  need nc

  kafka_up

  local TOPIC
  TOPIC="$(pycfg kafka_topic)"
  ensure_topic "$TOPIC" 3

  spark_start
  sleep 2
  producer_start

  echo "[✓] Stack started"
  echo "    Use '$0 logs' to tail Spark logs"
}

hardstop() {
  echo "[+] Stopping producer and Spark"
  producer_stop
  spark_stop
  echo "[+] Bringing down Docker Compose"
  docker compose down
  echo "[✓] Stopped"
}

status() {
  echo "Docker containers:"
  docker compose ps || true
  echo
  for name in spark producer; do
    if [[ -f "$LOG_DIR/$name.pid" ]]; then
      PID=$(cat "$LOG_DIR/$name.pid")
      if ps -p "$PID" >/dev/null 2>&1; then
        echo "$name: running (pid $PID)"
      else
        echo "$name: not running"
      fi
    else
      echo "$name: not running"
    fi
  done
}

stop() {
  echo "[+] Stopping producer and Spark"
  producer_stop
  spark_stop
  echo "[+] Stopping containers without removing volumes"
  docker compose stop
  echo "[✓] Stopped (volumes preserved)"
}
# add this to run.sh
softstop() {
  echo "[+] Stopping producer and Spark"
  producer_stop
  spark_stop
  echo "[+] Stopping containers without removing volumes"
  docker compose stop
  echo "[✓] Stopped (volumes preserved)"
}

logs() {
  echo "=== Tail Spark logs. Ctrl+C to exit ==="
  echo "File: $SPARK_LOG"
  tail -n 200 -f "$SPARK_LOG"
}

clean() {
  echo "[+] Removing checkpoints and outputs"
  rm -rf "$CHK_DIR" "$OUT_DIR"
  mkdir -p "$CHK_DIR" "$OUT_DIR"
  echo "[✓] Cleaned"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs) logs ;;
  clean) clean ;;
  hardstop) hardstop;;
  softstop) softstop;;
  producer_start) producer_start;;
  *) echo "Usage: $0 {start|stop|status|logs|clean}"; exit 1 ;;
esac
