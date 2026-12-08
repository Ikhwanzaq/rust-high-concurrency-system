#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

project=rhcs-sentinel
compose=(docker compose -p "$project" --profile sentinel)
cleanup() {
  "${compose[@]}" down --remove-orphans -v >/dev/null 2>&1 || true
}
cleanup
trap cleanup EXIT
"${compose[@]}" up -d

wait_port() {
  local port=$1
  for _ in $(seq 1 80); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && return 0
    sleep 0.1
  done
  echo "timed out waiting for port $port" >&2
  "${compose[@]}" ps >&2
  "${compose[@]}" logs >&2
  return 1
}

for port in 17379 17380 17381 27379 27380 27381 27382; do
  wait_port "$port"
done

redis_cli() {
  docker run --rm --network host redis:7.4 redis-cli --raw -h 127.0.0.1 -p "$1" "${@:2}"
}

for _ in $(seq 1 80); do
  quorum=$(redis_cli 27379 SENTINEL ckquorum mymaster 2>/dev/null || true)
  replicas=$(redis_cli 27379 SENTINEL replicas mymaster 2>/dev/null || true)
  replica_count=$(awk '$0 == "name" { count++ } END { print count + 0 }' <<<"$replicas")
  redis_master=$(redis_cli 27382 SENTINEL MASTER mymaster 2>/dev/null || true)
  redis_replica_count=$(awk '$0 == "num-slaves" { getline; print; exit }' <<<"$redis_master")
  redis_flags=$(awk '$0 == "flags" { getline; print; exit }' <<<"$redis_master")
  if [[ "$quorum" == OK* && "$replica_count" -ge 2 && "$redis_replica_count" -ge 2 &&
    "$redis_flags" == *master* && "$redis_flags" != *s_down* && "$redis_flags" != *o_down* ]]; then
    break
  fi
  sleep 0.25
done
[[ "$quorum" == OK* && "$replica_count" -ge 2 && "$redis_replica_count" -ge 2 &&
  "$redis_flags" == *master* && "$redis_flags" != *s_down* && "$redis_flags" != *o_down* ]]

kvd_addr=$(redis_cli 27379 SENTINEL get-master-addr-by-name mymaster)
redis_addr=$(redis_cli 27382 SENTINEL get-master-addr-by-name mymaster)
[[ "$kvd_addr" == "$redis_addr" ]]
kvd_ckquorum=$(redis_cli 27379 SENTINEL ckquorum mymaster)
redis_ckquorum=$(redis_cli 27382 SENTINEL ckquorum mymaster)
[[ "$kvd_ckquorum" == OK* && "$redis_ckquorum" == OK* ]]
kvd_fields=$(docker run --rm --network host redis:7.4 redis-cli --json -2 -h 127.0.0.1 -p 27379 SENTINEL MASTER mymaster)
redis_fields=$(docker run --rm --network host redis:7.4 redis-cli --json -2 -h 127.0.0.1 -p 27382 SENTINEL MASTER mymaster)
KVD_FIELDS="$kvd_fields" REDIS_FIELDS="$redis_fields" python3 - <<'PY'
import json
import os

def fields(raw):
    values = json.loads(raw)
    return {str(values[index]): str(values[index + 1])
            for index in range(0, len(values), 2)}

kvd = fields(os.environ["KVD_FIELDS"])
redis = fields(os.environ["REDIS_FIELDS"])
required = {
    "name", "ip", "port", "flags", "quorum", "config-epoch", "num-slaves",
    "num-other-sentinels", "down-after-milliseconds", "failover-timeout",
    "parallel-syncs",
}
if not required <= kvd.keys() or not required <= redis.keys():
    raise SystemExit(f"missing Sentinel master fields: KVD={kvd.keys()} Redis={redis.keys()}")
stable = {
    "name", "ip", "port", "config-epoch", "num-slaves",
    "down-after-milliseconds", "failover-timeout", "parallel-syncs",
    "role-reported",
}
for label, item in (("KVD", kvd), ("Redis", redis)):
    flags = set(item["flags"].split(","))
    if "master" not in flags or flags & {"s_down", "o_down"}:
        raise SystemExit(f"{label} Sentinel does not consider the master up: {item['flags']}")
mismatches = {
    key: (kvd[key], redis[key])
    for key in stable
    if kvd[key] != redis[key]
}
if mismatches:
    raise SystemExit(f"Sentinel master field mismatch: {mismatches}")
print(f"Sentinel Redis differential: PASS (get-master-addr, ckquorum, matching fields={len(stable)})")
PY
echo "redis-cli Sentinel discovery: PASS"
if python3 -c 'import redis.sentinel' >/dev/null 2>&1; then
  python3 - <<'PY'
from redis.sentinel import Sentinel

sentinel = Sentinel([("127.0.0.1", 27379)], socket_timeout=2)
print(f"redis-py Sentinel discovery: PASS ({sentinel.discover_master('mymaster')})")
PY
else
  echo "redis-py Sentinel discovery: SKIP (redis package unavailable)"
fi

split_brain_rejected=FAIL
docker compose -p "$project" --profile sentinel pause sentinel-replica-a sentinel-replica-b >/dev/null
sleep 2.5
split_reply=$(redis_cli 17379 INCR sentinel:split-check 2>&1 || true)
if [[ "$split_reply" == *"NOREPLICAS Not enough good replicas to write."* ]]; then
  split_brain_rejected=PASS
fi
docker compose -p "$project" --profile sentinel unpause sentinel-replica-a sentinel-replica-b >/dev/null
[[ "$split_brain_rejected" == PASS ]]
for _ in $(seq 1 80); do
  recovered=$(redis_cli 17379 SET sentinel:split-check recovered 2>/dev/null || true)
  [[ "$recovered" == OK ]] && break
  sleep 0.1
done
[[ "$recovered" == OK ]]

replica_a_id=$("${compose[@]}" ps -q sentinel-replica-a)
replica_b_id=$("${compose[@]}" ps -q sentinel-replica-b)
replica_a_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$replica_a_id")
replica_b_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$replica_b_id")
python3 - "$project" "$replica_a_ip" "$replica_b_ip" <<'PY'
import socket
import subprocess
import sys
import threading
import time

project, replica_a_ip, replica_b_ip = sys.argv[1:]
sentinel_addr = ("127.0.0.1", 27379)
host_ports = {
    "sentinel-master": 17379,
    replica_a_ip: 17380,
    replica_b_ip: 17381,
}

class RespError(str):
    pass

class Client:
    def __init__(self, address):
        self.sock = socket.create_connection(address, timeout=2)
        self.sock.settimeout(2)
        self.reader = self.sock.makefile("rb")

    def close(self):
        try:
            self.reader.close()
            self.sock.close()
        except OSError:
            pass

    def read(self):
        prefix = self.reader.read(1)
        if not prefix:
            raise ConnectionError("server closed connection")
        line = self.reader.readline()
        if not line.endswith(b"\r\n"):
            raise ConnectionError("invalid RESP line")
        value = line[:-2]
        if prefix == b"+":
            return value
        if prefix == b"-":
            return RespError(value.decode(errors="replace"))
        if prefix == b":":
            return int(value)
        if prefix == b"$":
            size = int(value)
            if size < 0:
                return None
            body = self.reader.read(size + 2)
            if len(body) != size + 2:
                raise ConnectionError("short bulk reply")
            return body[:-2]
        if prefix == b"*":
            size = int(value)
            if size < 0:
                return None
            return [self.read() for _ in range(size)]
        raise ConnectionError(f"unsupported RESP prefix: {prefix!r}")

    def call(self, *args):
        parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.sock.sendall(request)
        return self.read()

def discover():
    client = Client(sentinel_addr)
    try:
        value = client.call("SENTINEL", "get-master-addr-by-name", "mymaster")
    finally:
        client.close()
    if not isinstance(value, list) or len(value) != 2:
        raise ConnectionError(f"invalid sentinel discovery response: {value!r}")
    host, port = value[0].decode(), int(value[1])
    mapped = host_ports.get(host)
    if mapped is None:
        raise ConnectionError(f"unknown discovered KVD endpoint {host}:{port}")
    return host, port, ("127.0.0.1", mapped)

counter = b"sentinel:survival-counter"
acked_values = []
unacked_values = []
stop = threading.Event()
def load():
    client = None
    while not stop.is_set():
        try:
            if client is None:
                _, _, address = discover()
                client = Client(address)
            value = client.call("INCR", counter)
            if isinstance(value, RespError):
                if value.startswith("NOREPLICAS"):
                    client.close()
                    client = None
                    time.sleep(0.05)
                    continue
                raise RuntimeError(value)
            ack = client.call("WAIT", 1, 1500)
            if isinstance(ack, int) and ack >= 1:
                acked_values.append(value)
        except (OSError, ConnectionError, TimeoutError):
            if client is not None:
                client.close()
            client = None
            time.sleep(0.05)
    if client is not None:
        client.close()

def direct_incr(port):
    client = Client(("127.0.0.1", port))
    try:
        value = client.call("INCR", counter)
        if isinstance(value, RespError):
            raise RuntimeError(value)
        return value
    finally:
        client.close()

initial_host, initial_port, _ = discover()
if initial_host != "sentinel-master":
    raise SystemExit(f"expected initial master sentinel-master, got {initial_host}")
thread = threading.Thread(target=load, daemon=True)
thread.start()
time.sleep(1.0)
for _ in range(12):
    unacked_values.append(direct_incr(17379))
start = time.monotonic()
subprocess.run(
    ["docker", "compose", "-p", project, "--profile", "sentinel",
     "kill", "-s", "SIGKILL", "sentinel-master"],
    check=True,
    stdout=subprocess.DEVNULL,
)
deadline = time.monotonic() + 20
new_address = None
while time.monotonic() < deadline:
    try:
        host, port, address = discover()
        if host != initial_host or port != initial_port:
            new_address = (host, port, address)
            break
    except (OSError, ConnectionError, TimeoutError):
        pass
    time.sleep(0.1)
if new_address is None:
    stop.set()
    thread.join(timeout=3)
    raise SystemExit("Sentinel did not promote a replica within 20 seconds")
failover_ms = round((time.monotonic() - start) * 1000)
time.sleep(1.5)
stop.set()
thread.join(timeout=5)

host, port, address = new_address
client = Client(address)
try:
    final_counter = int(client.call("GET", counter) or 0)
finally:
    client.close()
survived = sum(value <= final_counter for value in acked_values)
lost_unacked = sum(value > final_counter for value in unacked_values)
if survived != len(acked_values):
    raise SystemExit(f"acknowledged writes lost: acked={len(acked_values)} survived={survived}")

subprocess.run(
    ["docker", "compose", "-p", project, "--profile", "sentinel", "up", "-d", "sentinel-master"],
    check=True,
    stdout=subprocess.DEVNULL,
)
old_master_rejoined = False
deadline = time.monotonic() + 20
while time.monotonic() < deadline:
    try:
        old = Client(("127.0.0.1", 17379))
        info = old.call("INFO", "replication")
        old.close()
        if isinstance(info, bytes) and b"role:slave" in info and b"master_link_status:up" in info:
            old_master_rejoined = True
            break
    except (OSError, ConnectionError, TimeoutError):
        pass
    time.sleep(0.1)
if not old_master_rejoined:
    raise SystemExit("old master did not rejoin as a replica")

print(
    f"sentinel failover_ms={failover_ms} acked_wait={len(acked_values)} "
    f"survived={survived} lost_unacked={lost_unacked} "
    "old_master_rejoined=PASS split_brain_rejected=PASS"
)
PY
