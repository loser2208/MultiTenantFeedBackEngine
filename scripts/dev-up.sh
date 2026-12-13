#!/usr/bin/env bash
# Start local Postgres 17 and ClickHouse as plain processes (no Docker).
# Data lives in ./.local (gitignored). Idempotent: safe to run twice.
set -euo pipefail
export LC_ALL="${LC_ALL:-en_US.UTF-8}" LANG="${LANG:-en_US.UTF-8}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOCAL="$ROOT/.local"
PG_BIN="${PG_BIN:-$(brew --prefix postgresql@17 2>/dev/null)/bin}"
PG_PORT="${PG_PORT:-55432}"
CH_TCP="${CH_TCP:-59000}"
CH_HTTP="${CH_HTTP:-58123}"
mkdir -p "$LOCAL"

# ---- Postgres ----
if [ ! -d "$LOCAL/pg" ]; then
  "$PG_BIN/initdb" -D "$LOCAL/pg" -U tributary --auth=trust -E UTF8 >/dev/null
  cat >> "$LOCAL/pg/postgresql.conf" <<CONF
port = $PG_PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = ''  # TCP only (socket paths >103 bytes fail on macOS)
max_connections = 200
shared_buffers = 512MB
synchronous_commit = on
log_min_messages = warning
CONF
fi
if ! "$PG_BIN/pg_ctl" -D "$LOCAL/pg" status >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$LOCAL/pg" -l "$LOCAL/pg.log" -w start >/dev/null
fi
"$PG_BIN/psql" -h 127.0.0.1 -p "$PG_PORT" -U tributary -d postgres -tc \
  "SELECT 1 FROM pg_database WHERE datname='tributary'" | grep -q 1 || \
  "$PG_BIN/createdb" -h 127.0.0.1 -p "$PG_PORT" -U tributary tributary
"$PG_BIN/psql" -h 127.0.0.1 -p "$PG_PORT" -U tributary -d postgres -tc \
  "SELECT 1 FROM pg_database WHERE datname='tributary_test'" | grep -q 1 || \
  "$PG_BIN/createdb" -h 127.0.0.1 -p "$PG_PORT" -U tributary tributary_test
echo "postgres: postgres://tributary@127.0.0.1:$PG_PORT/tributary"

# ---- ClickHouse ----
if command -v clickhouse >/dev/null 2>&1; then
  mkdir -p "$LOCAL/ch/data" "$LOCAL/ch/tmp" "$LOCAL/ch/user_files"
  if ! curl -sf "http://127.0.0.1:$CH_HTTP/ping" >/dev/null; then
    ( cd "$LOCAL/ch" && nohup clickhouse server -- \
        --tcp_port="$CH_TCP" --http_port="$CH_HTTP" --mysql_port=0 --postgresql_port=0 \
        --interserver_http_port=0 --listen_host=127.0.0.1 \
        --path="$LOCAL/ch/data/" --tmp_path="$LOCAL/ch/tmp/" --user_files_path="$LOCAL/ch/user_files/" --logger.log="$LOCAL/ch/server.log" \
        --logger.errorlog="$LOCAL/ch/error.log" --logger.level=warning \
        >"$LOCAL/ch/stdout.log" 2>&1 & )
    for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$CH_HTTP/ping" >/dev/null && break; sleep 0.5; done
  fi
  curl -sf "http://127.0.0.1:$CH_HTTP/ping" >/dev/null && echo "clickhouse: clickhouse://127.0.0.1:$CH_TCP" \
    || { echo "clickhouse failed to start; see $LOCAL/ch/error.log"; exit 1; }
else
  echo "clickhouse binary not found (brew install --cask clickhouse) — ClickHouse features disabled"
fi
