#!/usr/bin/env bash
set -euo pipefail

source /tmp/ef-load-env

PSQL=(docker exec my-postgres psql -U vova -d eventflow)

STORE_EXISTS="$("${PSQL[@]}" -tAc "select to_regclass('public.$STORE_TABLE') is not null;")"
if [ "$STORE_EXISTS" != "t" ]; then
  echo "=== run $RUN_ID ==="
  echo "store table absent (publisher lifecycle disabled)"
  exit 0
fi

echo "=== run $RUN_ID ==="
echo "--- status distribution (DB stores single-char codes) ---"
"${PSQL[@]}" -c \
  "select status,
          case status
            when 'U' then 'UNDEFINED'
            when 'N' then 'NEW'
            when 'P' then 'PUBLISHED'
            when 'A' then 'ACCEPTED'
            when 'H' then 'HANDLED'
            when 'F' then 'FAILED'
            when 'D' then 'DEAD'
            else status
          end as status_name,
          count(*)
   from $STORE_TABLE group by status order by status;"

echo "--- totals ---"
"${PSQL[@]}" -tAc "select 'events=' || count(*) from $STORE_TABLE;"

RETRY_EXISTS="$("${PSQL[@]}" -tAc "select to_regclass('public.$RETRY_TABLE') is not null;")"
if [ "$RETRY_EXISTS" = "t" ]; then
  "${PSQL[@]}" -tAc "select 'retry_rows=' || count(*) from $RETRY_TABLE;"
  echo "--- retry rows by kind/state/reason ---"
  "${PSQL[@]}" -c \
    "select retry_kind, state, reason, count(*) from $RETRY_TABLE group by 1,2,3;"
else
  echo "retry table absent (no durable retries expected for this profile)"
fi

echo "--- non-terminal events (expected: none) ---"
"${PSQL[@]}" -c \
  "select status, count(*) from $STORE_TABLE
   where status not in ('H','D','U') group by status;"
