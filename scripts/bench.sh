#!/usr/bin/env bash
# Throughput/latency of kvd vs Redis 7 on the same machine, same client, with
# persistence off, with an AOF fsynced every second, and with an AOF fsynced
# before every reply. Both servers run on the host network and write their AOF
# to the same filesystem (BENCH_DIR, default: a directory under this repo's
# target/). Redis is single-threaded by design, kvd uses every core. Results
# depend heavily on the machine and its disk: rerun locally.
set -euo pipefail
cd "$(dirname "$0")/.."
REQ=${REQ:-2000000}
REQ_ALWAYS=${REQ_ALWAYS:-200000} # every batch waits for an fsync
KV_PORT=6390 REDIS_PORT=6391
BENCH_DIR=${BENCH_DIR:-$PWD/target/bench-data}
cargo build -q --release
KVD=
cleanup() {
  [[ -n $KVD ]] && kill "$KVD" 2>/dev/null && wait "$KVD" 2>/dev/null
  docker rm -f rhcs-bench-redis >/dev/null 2>&1
  # Redis in the container writes as another uid.
  docker run --rm -v "$BENCH_DIR":/data redis:7.4-alpine sh -c 'rm -rf /data/*' >/dev/null 2>&1
  rm -rf "$BENCH_DIR"
  KVD=
}
trap cleanup EXIT

start() { # mode: off | everysec | always
  cleanup || true
  mkdir -p "$BENCH_DIR/kvd" "$BENCH_DIR/redis"
  local kv=() rd=(--save '' --appendonly no)
  if [[ $1 != off ]]; then
    kv=(--dir "$BENCH_DIR/kvd" --appendfsync "$1")
    rd=(--save '' --appendonly yes --appendfsync "$1")
  fi
  ./target/release/kvd --bind 127.0.0.1:$KV_PORT --metrics "" "${kv[@]}" >/dev/null 2>&1 &
  KVD=$!
  docker run -d --rm --name rhcs-bench-redis --network host -v "$BENCH_DIR/redis":/data \
    redis:7.4-alpine redis-server --port $REDIS_PORT "${rd[@]}" >/dev/null
  for port in $KV_PORT $REDIS_PORT; do
    for _ in $(seq 1 100); do (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null && break; sleep 0.1; done
  done
}

run() { # name port conns pipeline requests set_pct
  printf '%-6s c=%-3s P=%-3s set=%-4s ' "$1" "$3" "$4" "$6%"
  ./target/release/kvbench --addr 127.0.0.1:$2 --conns "$3" --pipeline "$4" --requests "$5" --set-pct "$6" \
    | sed -E 's/requests=[0-9]+ conns=[0-9]+ pipeline=[0-9]+ //'
}

for mode in ${MODES:-off everysec always}; do
  start $mode
  req=$REQ
  [[ $mode == always ]] && req=$REQ_ALWAYS
  echo "== persistence: $mode (kvbench, 32B values, 100k keys)"
  for cp in "50 1 20" "50 16 20" "200 16 20" "200 16 100"; do
    set -- $cp
    run kvd $KV_PORT "$1" "$2" "$req" "$3"
    run redis $REDIS_PORT "$1" "$2" "$req" "$3"
  done
  if [[ $mode == off ]]; then
    echo "== redis-benchmark (reference client, persistence off)"
    for port in $KV_PORT $REDIS_PORT; do
      echo "-- port $port"
      docker run --rm --network host redis:7.4-alpine \
        redis-benchmark -p $port -t set,get -n "$REQ" -c 50 -P 16 -r 100000 -q 2>/dev/null \
        | tr '\r' '\n' | grep "requests per second"
    done
  fi
done
