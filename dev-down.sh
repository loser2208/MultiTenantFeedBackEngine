#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOCAL="$ROOT/.local"
PG_BIN="${PG_BIN:-$(brew --prefix postgresql@17 2>/dev/null)/bin}"
"$PG_BIN/pg_ctl" -D "$LOCAL/pg" stop -m fast 2>/dev/null || true
pkill -f "clickhouse server.*$LOCAL/ch" 2>/dev/null || true
echo stopped
