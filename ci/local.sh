#!/usr/bin/env bash
# Local merge gate (GitHub Actions minutes are unavailable on this account).
#   ./ci/local.sh          fmt, clippy, tests, release build, docker, links
#   ./ci/local.sh --bench  also run scripts/bench.sh (kvd vs redis)
set -euo pipefail
cd "$(dirname "$0")/.."
ZSET_DIFF_PORT=${ZSET_DIFF_PORT:-16380}
step() { printf '\n== %s\n' "$*"; }
wait_for_kvd() {
  local port=$1
  for _ in $(seq 1 50); do
    if python3 -c 'import socket,sys; s=socket.create_connection(("127.0.0.1",int(sys.argv[1])),timeout=.1); s.settimeout(.1); s.sendall(b"*1\r\n$4\r\nPING\r\n"); assert s.makefile("rb").readline()==b"+PONG\r\n"' "$port" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  printf 'KVD on port %s did not become ready\n' "$port" >&2
  return 1
}
step "cargo fmt";    cargo fmt --all -- --check
step "cargo clippy"; cargo clippy -q --all-targets --locked -- -D warnings
step "cargo deny";   cargo deny check
step "cargo audit";  cargo audit
step "cargo test";   cargo test -q --locked
step "cluster checker RESP encoding regression"; python3 -m unittest discover -s scripts -p 'test_check_cluster_placement.py'
step "release tests (optimised timings)"; cargo test -q --release --locked --test server --test introspection --test persistence --test replication --test transactions --test pubsub
step "docker compose cluster and sentinel profile config"; docker compose --profile cluster --profile sentinel config -q
step "docker build"; docker build -q -t rust-high-concurrency-system:ci . >/dev/null
step "release build"; cargo build -q --release --bins --locked
step "docker smoke: serve load, SIGTERM must drain cleanly, restart must recover the volume"
docker_clean() {
  docker rm -f rhcs-ci rhcs-sets-diff-redis rhcs-zset-diff-redis rhcs-stream-diff-redis rhcs-notify-diff-redis rhcs-command-coverage-diff-redis rhcs-acl-diff-redis rhcs-introspection-diff-redis rhcs-lua-diff-redis rhcs-resp3-diff-redis rhcs-strings-diff-redis rhcs-strings-peer rhcs-strings-diff-kvd rhcs-cluster-a rhcs-cluster-b rhcs-cluster-c >/dev/null 2>&1
  docker volume rm -f rhcs-ci-data rhcs-strings-peer-data rhcs-cluster-a-data rhcs-cluster-b-data rhcs-cluster-c-data >/dev/null 2>&1
  true
}
docker_image_clean() {
  docker rmi -f rust-high-concurrency-system:ci >/dev/null 2>&1
  true
}
wait_for_redis() {
  local name=$1
  for _ in $(seq 1 50); do
    [[ $(docker exec "$name" redis-cli ping 2>/dev/null) == PONG ]] && return 0
    sleep 0.1
  done
  echo "Redis container $name did not become ready" >&2
  return 1
}
docker_clean
trap 'docker_clean; docker_image_clean' EXIT
docker run -d --name rhcs-ci -p 16379:6379 -v rhcs-ci-data:/data rust-high-concurrency-system:ci --dir /data >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
wait_for_kvd 16379
step "redis-cli MULTI/INCR/EXEC smoke"
txn_reply=$(printf 'MULTI\nINCR rhcs:txn-smoke\nEXEC\n' | docker run --rm -i --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379)
txn_reply=${txn_reply//$'\r'/}
printf '%s\n' "$txn_reply"
[[ "$txn_reply" == $'OK\nQUEUED\n1' ]]
step "redis-cli HSET/HGETALL smoke"
hash_reply=$(printf 'HSET rhcs:hash-smoke field value\nHGETALL rhcs:hash-smoke\n' | docker run --rm -i --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379)
hash_reply=${hash_reply//$'\r'/}
printf '%s\n' "$hash_reply"
[[ "$hash_reply" == $'1\nfield\nvalue' ]]
step "redis-cli list RPUSH/LRANGE/BLPOP and blocking timeout smoke"
list_reply=$(printf 'RPUSH rhcs:list-smoke one two\nLRANGE rhcs:list-smoke 0 -1\nBLPOP rhcs:list-smoke 0.1\nBLPOP rhcs:list-smoke 0.1\nBLPOP rhcs:list-smoke 0.01\n' | docker run --rm -i --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379)
list_reply=${list_reply//$'\r'/}
printf '%s\n' "$list_reply"
[[ "$list_reply" == $'2\none\ntwo\nrhcs:list-smoke\none\nrhcs:list-smoke\ntwo' ]]
step "redis-cli Set and keyspace SCAN TYPE smoke"
set_reply=$(printf 'SADD rhcs:set-smoke member\nSISMEMBER rhcs:set-smoke member\nSCARD rhcs:set-smoke\nSADD rhcs:scan:set member\nSET rhcs:scan:string value\n' | docker run --rm -i --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379)
set_reply=${set_reply//$'\r'/}
printf '%s\n' "$set_reply"
[[ "$set_reply" == $'1\n1\n1\n1\nOK' ]]
scan_pattern=$(docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379 --scan --pattern 'rhcs:scan:*')
scan_type_set=$(
  scan_cursor=0
  while :; do
    scan_page=$(docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16379 SCAN "$scan_cursor" MATCH 'rhcs:scan:*' TYPE set COUNT 1000)
    scan_cursor=${scan_page%%$'\n'*}
    [[ "$scan_cursor" =~ ^[0-9]+$ ]]
    if [[ "$scan_page" == *$'\n'* ]]; then
      printf '%s\n' "${scan_page#*$'\n'}"
    fi
    [[ "$scan_cursor" == 0 ]] && break
  done
)
python3 -c 'import sys; assert set(sys.stdin.read().splitlines()) == {"rhcs:scan:set", "rhcs:scan:string"}' <<<"$scan_pattern"
python3 -c 'import sys; assert set(sys.stdin.read().splitlines()) == {"rhcs:scan:set"}' <<<"$scan_type_set"
step "Redis 7.4 Set and collection SCAN differential"
docker run -d --name rhcs-sets-diff-redis -p 127.0.0.1:16385:6379 redis:7.4 >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16385) 2>/dev/null && break; sleep 0.1; done
for _ in $(seq 1 50); do
  [[ $(docker exec rhcs-sets-diff-redis redis-cli ping 2>/dev/null) == PONG ]] && break
  sleep 0.1
done
[[ $(docker exec rhcs-sets-diff-redis redis-cli ping 2>/dev/null) == PONG ]]
python3 scripts/sets_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16385
step "Redis 7.4 Strings, Bitmap, and HyperLogLog differential"
docker run -d --network host --entrypoint kvd --name rhcs-strings-diff-kvd rust-high-concurrency-system:ci --bind 127.0.0.1:16388 --metrics "" --maxmemory 64mb >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16388) 2>/dev/null && break; sleep 0.1; done
wait_for_kvd 16388
docker run -d --network host --entrypoint kvd --name rhcs-strings-peer -v rhcs-strings-peer-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16386 --metrics "" --dir /data >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16386) 2>/dev/null && break; sleep 0.1; done
wait_for_kvd 16386
docker run -d --network host --name rhcs-strings-diff-redis redis:7.4 --port 16387 >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16387) 2>/dev/null && break; sleep 0.1; done
for _ in $(seq 1 50); do
  [[ $(docker exec rhcs-strings-diff-redis redis-cli -p 16387 ping 2>/dev/null) == PONG ]] && break
  sleep 0.1
done
[[ $(docker exec rhcs-strings-diff-redis redis-cli -p 16387 ping 2>/dev/null) == PONG ]]
python3 scripts/strings_bits_hll_diff.py --kvd 127.0.0.1:16388 --redis 127.0.0.1:16387 --kvd-peer 16386
step "Redis 7.4 sorted-set TCP differential"
docker run -d --name rhcs-zset-diff-redis -p "127.0.0.1:${ZSET_DIFF_PORT}:6379" redis:7.4 >/dev/null
wait_for_redis rhcs-zset-diff-redis
python3 scripts/zset_diff.py --kvd 127.0.0.1:16379 --redis "127.0.0.1:${ZSET_DIFF_PORT}"
step "Redis 7.4 streams TCP differential"
docker run -d --name rhcs-stream-diff-redis -p 127.0.0.1:16381:6379 redis:7.4 >/dev/null
wait_for_redis rhcs-stream-diff-redis
python3 scripts/stream_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16381
step "stream consumer-group at-least-once TCP test"
python3 scripts/stream_at_least_once.py --addr 127.0.0.1:16379
step "Redis 7.4 keyspace notification differential"
docker run -d --name rhcs-notify-diff-redis -p 127.0.0.1:16389:6379 redis:7.4 >/dev/null
wait_for_redis rhcs-notify-diff-redis
python3 scripts/keyspace_notifications_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16389
step "Redis 7.4 command coverage differential (RESP2 and RESP3)"
docker run -d --name rhcs-command-coverage-diff-redis -p 127.0.0.1:16390:6379 mirror.gcr.io/library/redis:7.4-alpine >/dev/null
wait_for_redis rhcs-command-coverage-diff-redis
python3 scripts/command_coverage_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16390
step "Redis 7.4 Lua scripting differential"
docker run -d --name rhcs-lua-diff-redis -p 127.0.0.1:16383:6379 redis:7.4 >/dev/null
wait_for_redis rhcs-lua-diff-redis
python3 scripts/lua_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16383
step "Redis 7.4 ACL category and authorization differential"
docker run -d --name rhcs-acl-diff-redis -p 127.0.0.1:16382:6379 redis:7.4 >/dev/null
wait_for_redis rhcs-acl-diff-redis
python3 scripts/acl_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16382
step "Redis 7.4 server introspection differential (RESP2 and RESP3)"
docker run -d --name rhcs-introspection-diff-redis -p 127.0.0.1:16391:6379 mirror.gcr.io/library/redis:7.4-alpine >/dev/null
wait_for_redis rhcs-introspection-diff-redis
python3 scripts/introspection_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16391
step "Redis 7.4 RESP3 and client-tracking differential"
docker run -d --name rhcs-resp3-diff-redis -p 127.0.0.1:16384:6379 redis:7.4 >/dev/null
wait_for_redis rhcs-resp3-diff-redis
python3 scripts/resp3_tracking_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16384
./target/release/kvbench --addr 127.0.0.1:16379 --conns 8 --requests 20000
step "three-node cluster routing and Redis CLI smoke"
docker run -d --entrypoint kvd --network host --name rhcs-cluster-a -v rhcs-cluster-a-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16400 --metrics "" --dir /data --cluster-enabled >/dev/null
docker run -d --entrypoint kvd --network host --name rhcs-cluster-b -v rhcs-cluster-b-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16401 --metrics "" --dir /data --cluster-enabled >/dev/null
docker run -d --entrypoint kvd --network host --name rhcs-cluster-c -v rhcs-cluster-c-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16402 --metrics "" --dir /data --cluster-enabled >/dev/null
for port in 16400 16401 16402; do
  for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null && break; sleep 0.1; done
done
./target/release/kvd-cluster create 127.0.0.1:16400 127.0.0.1:16401 127.0.0.1:16402
cluster_key=$(python3 - <<'PY'
def slot(key):
    start = key.find(b"{")
    if start >= 0:
        end = key.find(b"}", start + 1)
        if end > start + 1:
            key = key[start + 1:end]
    crc = 0
    for byte in key:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xffff if crc & 0x8000 else (crc << 1) & 0xffff
    return crc & 0x3fff
for index in range(100000):
    key = f"cluster-smoke-{index}".encode()
    if 5461 <= slot(key) <= 10922:
        print(key.decode())
        break
else:
    raise SystemExit("no key found in node B's slot range")
PY
)
redis_set=$(docker run --rm --network host redis:7.4 redis-cli -c --raw -h 127.0.0.1 -p 16400 SET "$cluster_key" cluster-value)
redis_get=$(docker run --rm --network host redis:7.4 redis-cli -c --raw -h 127.0.0.1 -p 16402 GET "$cluster_key")
[[ "$redis_set" == "OK" && "$redis_get" == "cluster-value" ]]
cluster_bench=$(docker run --rm --network host redis:7.4 redis-benchmark --cluster -h 127.0.0.1 -p 16400 -t set,get -n 1000 -c 10 -P 16 -r 1000 -q)
printf '%s\n' "$cluster_bench"
cluster_check=$(docker run --rm --network host redis:7.4 redis-cli --cluster check 127.0.0.1:16400)
printf '%s\n' "$cluster_check"
[[ "$cluster_check" == *"All 16384 slots covered."* ]]
./target/release/kvd-cluster check --seed 127.0.0.1:16400
step "live cluster reshard under eight-client load"
node_a=$(docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16400 CLUSTER MYID)
node_b=$(docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16401 CLUSTER MYID)
node_c=$(docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p 16402 CLUSTER MYID)
for port in 16400 16401 16402; do
  docker run --rm --network host redis:7.4 redis-cli -h 127.0.0.1 -p "$port" FLUSHALL >/dev/null
done
load_tag=$(python3 - <<'PY'
def slot(key):
    start = key.find(b"{")
    if start >= 0:
        end = key.find(b"}", start + 1)
        if end > start + 1:
            key = key[start + 1:end]
    crc = 0
    for byte in key:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xffff if crc & 0x8000 else (crc << 1) & 0xffff
    return crc & 0x3fff
for index in range(100000):
    tag = f"live-{index}"
    if slot(f"{{{tag}}}".encode()) < 2048:
        print(tag)
        break
PY
)
counter_prefix="cluster-counter"
list_key="cluster-list{$load_tag}"
cluster_work_dir="${HOME:-.}"
ready_file="$cluster_work_dir/cluster-live-ready-$$"
state_file="$cluster_work_dir/cluster-live-state.json"
cluster_log="$cluster_work_dir/cluster-live-reshard.log"
python3 scripts/cluster_load.py --seed 127.0.0.1:16400 --counter-prefix "$counter_prefix" --list "$list_key" --tasks 8 --increments 10000 --seed-keys 2000 --delay-ms 1 --ready-file "$ready_file" --state-file "$state_file" > "$cluster_log" 2>&1 &
load_pid=$!
for _ in $(seq 1 100); do [[ -f "$ready_file" ]] && break; sleep 0.1; done
[[ -f "$ready_file" ]]
reshard_start=$(date +%s%N)
reshard_a=$(./target/release/kvd-cluster reshard --seed 127.0.0.1:16400 --from "$node_a" --to "$node_b" --slots 4096)
printf '%s\n' "$reshard_a"
reshard_b=$(./target/release/kvd-cluster reshard --seed 127.0.0.1:16401 --from "$node_b" --to "$node_c" --slots 2048)
printf '%s\n' "$reshard_b"
reshard_finish=$(date +%s%N)
load_status=0
wait "$load_pid" || load_status=$?
cat "$cluster_log"
rm -f "$ready_file"
[[ $load_status == 0 ]]
keys_a=$(sed -n 's/.*keys=\([0-9][0-9]*\).*/\1/p' <<<"$reshard_a" | tail -n 1)
keys_b=$(sed -n 's/.*keys=\([0-9][0-9]*\).*/\1/p' <<<"$reshard_b" | tail -n 1)
keys_migrated=$(( ${keys_a:-0} + ${keys_b:-0} ))
reshard_elapsed_ms=$(( (reshard_finish - reshard_start) / 1000000 ))
((reshard_elapsed_ms == 0)) && reshard_elapsed_ms=1
printf 'live_reshard keys_migrated=%s keys_per_sec=%s elapsed_ms=%s\n' "$keys_migrated" "$((keys_migrated * 1000 / reshard_elapsed_ms))" "$reshard_elapsed_ms"
python3 scripts/check_cluster_placement.py --a 127.0.0.1:16400 --b 127.0.0.1:16401 --c 127.0.0.1:16402 --counter-prefix "$counter_prefix" --list "$list_key"
step "restart all cluster nodes from AOF"
for node in a b c; do docker stop -t 10 "rhcs-cluster-$node" >/dev/null; docker rm "rhcs-cluster-$node" >/dev/null; done
docker run -d --entrypoint kvd --network host --name rhcs-cluster-a -v rhcs-cluster-a-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16400 --metrics "" --dir /data --cluster-enabled >/dev/null
docker run -d --entrypoint kvd --network host --name rhcs-cluster-b -v rhcs-cluster-b-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16401 --metrics "" --dir /data --cluster-enabled >/dev/null
docker run -d --entrypoint kvd --network host --name rhcs-cluster-c -v rhcs-cluster-c-data:/data rust-high-concurrency-system:ci --bind 127.0.0.1:16402 --metrics "" --dir /data --cluster-enabled >/dev/null
for port in 16400 16401 16402; do
  for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null && break; sleep 0.1; done
done
./target/release/kvd-cluster check --seed 127.0.0.1:16400
redis_cli_reply=$(docker run --rm --network host redis:7.4 redis-cli --cluster check 127.0.0.1:16400)
printf '%s\n' "$redis_cli_reply"
[[ "$redis_cli_reply" == *"All 16384 slots covered."* ]]
python3 scripts/cluster_load.py --seed 127.0.0.1:16400 --counter-prefix "$counter_prefix" --list "$list_key" --verify-state-file "$state_file"
python3 scripts/check_cluster_placement.py --a 127.0.0.1:16400 --b 127.0.0.1:16401 --c 127.0.0.1:16402 --counter-prefix "$counter_prefix" --list "$list_key"
step "docker smoke: redis-cli SUBSCRIBE receives a node-local PUBLISH"
docker run --rm --network host redis:7.4-alpine sh -ec '
  redis-cli -h 127.0.0.1 -p 16379 --raw SUBSCRIBE rhcs-ci-smoke > /tmp/sub.out &
  sub=$!
  trap "kill $sub 2>/dev/null || true; wait $sub 2>/dev/null || true" EXIT
  for _ in $(seq 1 50); do grep -q "^subscribe$" /tmp/sub.out && break; sleep 0.1; done
  grep -q "^subscribe$" /tmp/sub.out
  [ "$(redis-cli -h 127.0.0.1 -p 16379 --raw PUBLISH rhcs-ci-smoke delivered)" = 1 ]
  for _ in $(seq 1 50); do grep -q "^delivered$" /tmp/sub.out && break; sleep 0.1; done
  grep -q "^message$" /tmp/sub.out
  grep -q "^delivered$" /tmp/sub.out
'
docker stop -t 10 rhcs-ci >/dev/null
docker logs rhcs-ci 2>&1 | grep -q "shutdown complete"
[[ $(docker inspect -f '{{.State.ExitCode}}' rhcs-ci) == 0 ]]
docker start rhcs-ci >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
exec 3<>/dev/tcp/127.0.0.1/16379; printf 'DBSIZE\r\n' >&3; read -r -t 5 keys <&3; exec 3<&-
keys=${keys//[!0-9]/}; echo "keys after restart: $keys"; [[ $keys -gt 1000 ]]
step "hadolint";     docker run --rm -i hadolint/hadolint:v2.12.0 hadolint --ignore DL3006 --ignore DL3059 - < Dockerfile
step "markdown links"; python3 scripts/check_links.py
step "Sentinel failover demo"; ./scripts/demo-sentinel.sh
if [[ ${1:-} == --bench ]]; then step "bench"; ./scripts/bench.sh; fi
printf '\nlocal CI: PASS\n'
