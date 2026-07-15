#!/usr/bin/env bash
# End-to-end assertion: prove data actually flowed Kafka → Spark → ClickHouse.
# Queries ClickHouse over HTTP (:8123) and fails loudly if the aggregation table
# is empty. Used by `make verify` / `make demo` and the CI smoke test.
set -euo pipefail

CH_URL="${CH_URL:-http://localhost:8123}"
CH_USER="${CH_USER:-default}"
CH_PASS="${CH_PASS:-clickhouse}"

q() {
  curl -sf -u "${CH_USER}:${CH_PASS}" "${CH_URL}/?database=streaming" --data-binary "$1"
}

echo "==> ClickHouse ping"
curl -sf "${CH_URL}/ping" >/dev/null && echo "    ok"

echo "==> Table row counts"
agg_rows=$(q "SELECT count() FROM trip_aggregations" | tr -d '[:space:]')
ano_rows=$(q "SELECT count() FROM anomalies"         | tr -d '[:space:]')
mv_rows=$(q  "SELECT count() FROM live_trips_per_minute" | tr -d '[:space:]')
echo "    trip_aggregations   = ${agg_rows}"
echo "    anomalies           = ${ano_rows}"
echo "    live_trips_per_minute = ${mv_rows}"

echo "==> Sample: top zones by trips (last 30 min)"
q "SELECT location_id, sum(trip_count) AS trips, round(avg(avg_fare),2) AS avg_fare
   FROM trip_aggregations
   WHERE window_start > now() - INTERVAL 30 MINUTE
   GROUP BY location_id ORDER BY trips DESC LIMIT 5
   FORMAT PrettyCompact" || true

if [ "${agg_rows:-0}" -gt 0 ]; then
  echo "==> PASS — aggregations reached ClickHouse (${agg_rows} rows)"
  exit 0
else
  echo "==> FAIL — trip_aggregations is empty. Check:  make aggregate  (job logs)" >&2
  exit 1
fi
