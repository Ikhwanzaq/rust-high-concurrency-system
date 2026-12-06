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
step "release tests (optimised timings)"; cargo test -q --release --locked --test server
step "docker build"; docker build -q -t rust-high-concurrency-system:ci . >/dev/null
step "release build"; cargo build -q --release --locked
step "docker smoke: persistence survives SIGTERM and restart"
docker rm -f rhcs-ci >/dev/null 2>&1 || true
volume="rhcs-ci-data-$$"
docker volume create "$volume" >/dev/null
trap 'docker rm -f rhcs-ci >/dev/null 2>&1 || true; docker volume rm "$volume" >/dev/null 2>&1 || true' EXIT
docker run -d --name rhcs-ci -v "$volume:/data" -p 16379:6379 rust-high-concurrency-system:ci >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
./target/release/kvbench --addr 127.0.0.1:16379 --conns 8 --requests 20000
python3 -c 'import socket; s=socket.create_connection(("127.0.0.1",16379)); s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"); assert s.recv(1024)==b"+OK\r\n"'
docker stop -t 10 rhcs-ci >/dev/null
docker logs rhcs-ci 2>&1 | grep -q "shutdown complete"
[[ $(docker inspect -f '{{.State.ExitCode}}' rhcs-ci) == 0 ]]
docker rm rhcs-ci >/dev/null
docker run -d --name rhcs-ci -v "$volume:/data" -p 16379:6379 rust-high-concurrency-system:ci >/dev/null
for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/16379) 2>/dev/null && break; sleep 0.1; done
python3 -c 'import socket; s=socket.create_connection(("127.0.0.1",16379)); s.sendall(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"); assert s.recv(1024)==b"$1\r\nv\r\n"'
docker stop -t 10 rhcs-ci >/dev/null
docker logs rhcs-ci 2>&1 | grep -q "shutdown complete"
[[ $(docker inspect -f '{{.State.ExitCode}}' rhcs-ci) == 0 ]]
step "hadolint";     docker run --rm -i hadolint/hadolint:v2.12.0 hadolint --ignore DL3006 --ignore DL3059 - < Dockerfile
step "markdown links"; python3 scripts/check_links.py
if [[ ${1:-} == --bench ]]; then step "bench"; ./scripts/bench.sh; fi
printf '\nlocal CI: PASS\n'
