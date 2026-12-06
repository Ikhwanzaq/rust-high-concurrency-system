#!/usr/bin/env bash
# Throughput/latency of kvd vs Redis 7 on the same machine, same client.
# Both servers run on the host network; Redis is single-threaded by design,
# kvd uses every core. Results depend heavily on the machine: rerun locally.
set -euo pipefail
cd "$(dirname "$0")/.."
REQ=${REQ:-2000000}
KV_PORT=6390 REDIS_PORT=6391
cargo build -q --release
docker rm -f rhcs-bench-redis >/dev/null 2>&1 || true
./target/release/kvd --bind 127.0.0.1:$KV_PORT --metrics "" >/dev/null 2>&1 &
KVD=$!
docker run -d --rm --name rhcs-bench-redis --network host redis:7.4-alpine \
  redis-server --port $REDIS_PORT --save '' --appendonly no >/dev/null
trap 'kill $KVD 2>/dev/null; docker rm -f rhcs-bench-redis >/dev/null 2>&1' EXIT
sleep 1

run() { # name port conns pipeline
  printf '%-6s c=%-3s P=%-3s ' "$1" "$3" "$4"
  ./target/release/kvbench --addr 127.0.0.1:$2 --conns "$3" --pipeline "$4" --requests "$REQ" \
    | sed -E 's/requests=[0-9]+ conns=[0-9]+ pipeline=[0-9]+ //'
}
echo "== kvbench (80% GET / 20% SET, 32B values, 100k keys)"
for cp in "50 1" "50 16" "200 16"; do
  set -- $cp
  run kvd $KV_PORT "$1" "$2"
  run redis $REDIS_PORT "$1" "$2"
done
echo "== redis-benchmark (reference client)"
for port in $KV_PORT $REDIS_PORT; do
  echo "-- port $port"
  docker run --rm --network host redis:7.4-alpine \
    redis-benchmark -p $port -t set,get -n "$REQ" -c 50 -P 16 -r 100000 -q 2>/dev/null \
    | tr '\r' '\n' | grep "requests per second"
done
