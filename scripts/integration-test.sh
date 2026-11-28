#!/usr/bin/env bash
# Menjalankan unit test + integration test terhadap service sungguhan
# (RabbitMQ, Redis, MySQL, PostgreSQL) di Docker. Lihat docs/testing.md.
#
# Pemakaian:
#   scripts/integration-test.sh                 # semua package
#   scripts/integration-test.sh ./adapters/db/  # package tertentu
#   RUN='NoLoss' scripts/integration-test.sh ./adapters/rabbitmq/
#   KEEP=1 scripts/integration-test.sh          # container tidak dimatikan
#
# Exit code = exit code go test (0 = semua lulus).
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f docker-compose.test.yml)
PKGS=("$@")
[ ${#PKGS[@]} -eq 0 ] && PKGS=(./...)

cleanup() {
  if [ "${KEEP:-0}" != "1" ]; then
    echo "==> Mematikan container test"
    "${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
  else
    echo "==> KEEP=1: container tetap berjalan (matikan: ${COMPOSE[*]} down -v)"
  fi
}
trap cleanup EXIT

echo "==> Menyalakan service test (menunggu sampai healthy)"
"${COMPOSE[@]}" up -d --wait

export GMB_RABBIT_URL='amqp://guest:guest@localhost:25672/'
export GMB_REDIS_ADDR='localhost:26379'
export GMB_MYSQL_DSN='root:pass@tcp(localhost:23306)/gmb?parseTime=true'
export GMB_PG_DSN='postgres://postgres:pass@localhost:25432/gmb?sslmode=disable'
export GMB_RABBIT_CONTAINER='gmb-test-rabbit'
export GMB_REDIS_CONTAINER='gmb-test-redis'

echo "==> go vet"
go vet ./...
go vet -tags integration ./...

ARGS=(-p 1 -race -count=1 -tags integration -timeout 15m -v)
[ -n "${RUN:-}" ] && ARGS+=(-run "$RUN")

echo "==> go test ${ARGS[*]} ${PKGS[*]}"
LOG=$(mktemp)
set +e
go test "${ARGS[@]}" "${PKGS[@]}" 2>&1 | tee "$LOG"
STATUS=${PIPESTATUS[0]}
set -e

echo
echo "==> Ringkasan"
echo "PASS: $(grep -c -- '^--- PASS' "$LOG" || true)  FAIL: $(grep -c -- '^--- FAIL' "$LOG" || true)  SKIP: $(grep -c -- '^--- SKIP' "$LOG" || true)  DATA RACE: $(grep -c 'WARNING: DATA RACE' "$LOG" || true)"
if grep -q -- '^--- SKIP' "$LOG"; then
  echo "Test yang di-skip (bukan berarti lulus):"
  grep -A1 -- '^--- SKIP' "$LOG" | grep -v -- '^--$' | sed 's/^/  /'
fi
rm -f "$LOG"
exit "$STATUS"
