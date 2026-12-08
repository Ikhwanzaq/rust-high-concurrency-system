#!/usr/bin/env bash
# Local merge gate (GitHub Actions minutes are unavailable on this account).
#   ./ci/local.sh          fmt, clippy, tests, release build, docker, links
#   ./ci/local.sh --bench  also run scripts/bench.sh (kvd vs redis)
set -euo pipefail
cd "$(dirname "$0")/.."
step() { printf '\n== %s\n' "$*"; }
step "cargo fmt";    cargo fmt --all -- --check
step "cargo clippy"; cargo clippy -q --all-targets --locked -- -D warnings
step "cargo test";   cargo test -q --locked
step "release tests (optimised timings)"; cargo test -q --release --locked --test server --test persistence --test replication --test transactions
step "docker build"; docker build -q -t rust-high-concurrency-system:ci . >/dev/null
step "release build"; cargo build -q --release --locked
step "docker smoke: serve load, SIGTERM must drain cleanly, restart must recover the volume"
docker_clean() {
  docker rm -f rhcs-ci rhcs-zset-diff-redis >/dev/null 2>&1
  docker volume rm -f rhcs-ci-data >/dev/null 2>&1
  true
}
docker_clean
trap docker_clean EXIT
docker run -d --name rhcs-ci -p 16379:6379 -v rhcs-ci-data:/data rust-high-concurrency-system:ci --dir /data >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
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
step "Redis 7.4 sorted-set TCP differential"
docker run -d --name rhcs-zset-diff-redis -p 127.0.0.1:16380:6379 redis:7.4 >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16380) 2>/dev/null && break; sleep 0.1; done
python3 scripts/zset_diff.py --kvd 127.0.0.1:16379 --redis 127.0.0.1:16380
./target/release/kvbench --addr 127.0.0.1:16379 --conns 8 --requests 20000
docker stop -t 10 rhcs-ci >/dev/null
docker logs rhcs-ci 2>&1 | grep -q "shutdown complete"
[[ $(docker inspect -f '{{.State.ExitCode}}' rhcs-ci) == 0 ]]
docker start rhcs-ci >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
exec 3<>/dev/tcp/127.0.0.1/16379; printf 'DBSIZE\r\n' >&3; read -r -t 5 keys <&3; exec 3<&-
keys=${keys//[!0-9]/}; echo "keys after restart: $keys"; [[ $keys -gt 1000 ]]
step "hadolint";     docker run --rm -i hadolint/hadolint:v2.12.0 hadolint --ignore DL3006 --ignore DL3059 - < Dockerfile
step "markdown links"; python3 scripts/check_links.py
if [[ ${1:-} == --bench ]]; then step "bench"; ./scripts/bench.sh; fi
printf '\nlocal CI: PASS\n'
