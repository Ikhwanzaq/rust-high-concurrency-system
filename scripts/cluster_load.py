#!/usr/bin/env python3
import argparse
import collections
import json
import socket
import threading
import time
from pathlib import Path


def encode(args):
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def key_slot(key):
    start = key.find(b"{")
    if start >= 0:
        end = key.find(b"}", start + 1)
        if end > start + 1:
            key = key[start + 1 : end]
    crc = 0
    for byte in key:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc & 0x3FFF


class Connection:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=10)
        self.sock.settimeout(30)
        self.reader = self.sock.makefile("rb")

    def read_reply(self):
        prefix = self.reader.read(1)
        if not prefix:
            raise RuntimeError("server closed a cluster connection")
        line = self.reader.readline()
        if not line.endswith(b"\r\n"):
            raise RuntimeError("malformed RESP line")
        value = line[:-2]
        if prefix == b"+":
            return value.decode()
        if prefix == b"-":
            return ("error", value.decode())
        if prefix == b":":
            return int(value)
        if prefix == b"$":
            length = int(value)
            if length < 0:
                return None
            payload = self.reader.read(length + 2)
            if len(payload) != length + 2 or not payload.endswith(b"\r\n"):
                raise RuntimeError("malformed RESP bulk")
            return payload[:-2]
        if prefix == b"*":
            length = int(value)
            if length < 0:
                return None
            return [self.read_reply() for _ in range(length)]
        raise RuntimeError(f"unexpected RESP type {prefix!r}")

    def command(self, args):
        self.sock.sendall(encode(args))
        return self.read_reply()

    def close(self):
        self.reader.close()
        self.sock.close()


class ClusterClient:
    def __init__(self, seed):
        self.seed = seed
        self.connections = {}
        self.current = seed

    def command(self, args):
        asking = False
        retry_deadline = None
        redirects = 0
        while redirects < 8:
            connection = self.connections.get(self.current)
            if connection is None:
                connection = Connection(self.current)
                self.connections[self.current] = connection
            if asking:
                reply = connection.command(["ASKING"])
                if reply != "OK":
                    raise RuntimeError(f"ASKING failed: {reply}")
            result = connection.command(args)
            if not (isinstance(result, tuple) and result[0] == "error"):
                return result
            words = result[1].split()
            if words and words[0] == "TRYAGAIN":
                if retry_deadline is None:
                    retry_deadline = time.monotonic() + 5.25
                if time.monotonic() >= retry_deadline:
                    raise RuntimeError(f"too many TRYAGAIN replies for {args[0]}")
                time.sleep(0.005)
                continue
            if len(words) != 3 or words[0] not in ("MOVED", "ASK"):
                raise RuntimeError(f"cluster command failed: {result[1]}")
            self.current = words[2]
            asking = words[0] == "ASK"
            retry_deadline = None
            redirects += 1
        raise RuntimeError(f"too many cluster redirects for {args[0]}")

    def close(self):
        for connection in self.connections.values():
            connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", required=True)
    parser.add_argument("--counter-prefix", default="cluster-counter")
    parser.add_argument("--list", dest="list_key", required=True)
    parser.add_argument("--tasks", type=int, default=8)
    parser.add_argument("--increments", type=int, default=10_000)
    parser.add_argument("--seed-keys", type=int, default=0)
    parser.add_argument("--delay-ms", type=float, default=0)
    parser.add_argument("--ready-file")
    parser.add_argument("--state-file")
    parser.add_argument("--verify-state-file")
    args = parser.parse_args()
    if args.verify_state_file:
        state = json.loads(Path(args.verify_state_file).read_text())
        client = ClusterClient(args.seed)
        counter_sum = 0
        for index in range(state["increments"]):
            value = client.command(["GET", counter_key(args.counter_prefix, index)])
            if value is None:
                raise SystemExit(f"counter {index} is missing after restart")
            counter_sum += int(value)
        remaining = client.command(["LRANGE", args.list_key, "0", "-1"])
        assert_stream_state(client, state["stream_key"])
        client.close()
        expected_remaining = [bytes.fromhex(value) for value in state["list_remaining"]]
        if counter_sum != state["acked_incr"] or remaining != expected_remaining:
            raise SystemExit("AOF restart state does not match the live-reshard result")
        print(
            f"aof_restart acked_incr={state['acked_incr']} counter_sum={counter_sum} "
            f"list_remaining={len(remaining)} stream_pending=1 state=PASS"
        )
        return

    if args.increments % args.tasks:
        raise SystemExit("--increments must be divisible by --tasks")
    stream_key = stream_key_in_moved_slot()

    errors = []
    pushed = []
    popped = []
    acknowledged = 0
    lock = threading.Lock()

    setup = ClusterClient(args.seed)
    if setup.command(["LPUSH", args.list_key, "seed"]) < 1:
        raise SystemExit("initial list seed failed")
    seeded = 0
    tag_index = 0
    while seeded < args.seed_keys:
        tag = f"reshard-{tag_index}"
        tag_index += 1
        if key_slot(f"{{{tag}}}".encode()) >= 2048:
            continue
        result = setup.command(["SET", f"cluster-seed-{seeded}{{{tag}}}", "seed"])
        if result != "OK":
            raise SystemExit(f"seed SET returned {result!r}")
        seeded += 1
    if setup.command(["XADD", stream_key, "1-0", "field", "value"]) != b"1-0":
        raise SystemExit("grouped stream seed entry failed")
    if (
        setup.command(["XGROUP", "CREATE", stream_key, "workers", "0-0"]) != "OK"
        or not setup.command(
            [
                "XREADGROUP",
                "GROUP",
                "workers",
                "consumer-1",
                "STREAMS",
                stream_key,
                ">",
            ]
        )
    ):
        raise SystemExit("grouped stream seed group or pending entry failed")
    setup.close()
    if args.ready_file:
        Path(args.ready_file).write_text("ready\n")

    def worker(task):
        nonlocal acknowledged
        client = ClusterClient(args.seed)
        local_pushed = []
        local_popped = []
        local_acked = 0
        try:
            for index in range(task, args.increments, args.tasks):
                result = client.command(
                    ["INCR", counter_key(args.counter_prefix, index)]
                )
                if result != 1:
                    raise RuntimeError(f"INCR returned {result!r}")
                local_acked += 1
                value = f"task-{task}-{index}"
                if client.command(["LPUSH", args.list_key, value]) < 1:
                    raise RuntimeError("LPUSH returned an invalid list length")
                local_pushed.append(value.encode())
                item = client.command(["LPOP", args.list_key])
                if item is None:
                    raise RuntimeError("LPOP returned null after LPUSH")
                local_popped.append(item)
                if args.delay_ms > 0:
                    time.sleep(args.delay_ms / 1000)
        except Exception as error:
            errors.append(str(error))
        finally:
            client.close()
            with lock:
                acknowledged += local_acked
                pushed.extend(local_pushed)
                popped.extend(local_popped)

    threads = [
        threading.Thread(target=worker, args=(task,))
        for task in range(args.tasks)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise SystemExit("; ".join(errors))

    client = ClusterClient(args.seed)
    counter_sum = 0
    for index in range(args.increments):
        value = client.command(["GET", counter_key(args.counter_prefix, index)])
        if value is None:
            raise SystemExit(f"counter {index} is missing")
        counter_sum += int(value)
    remaining = client.command(["LRANGE", args.list_key, "0", "-1"])
    assert_stream_state(client, stream_key)
    client.close()
    expected = collections.Counter(pushed + [b"seed"])
    actual = collections.Counter(popped + remaining)
    if expected != actual:
        raise SystemExit("list conservation check failed")
    if counter_sum != acknowledged or acknowledged != args.increments:
        raise SystemExit(
            f"INCR conservation failed: acked={acknowledged} counter={counter_sum}"
        )
    if args.state_file:
        Path(args.state_file).write_text(
            json.dumps(
                {
                    "increments": args.increments,
                    "acked_incr": acknowledged,
                    "list_remaining": [value.hex() for value in remaining],
                    "stream_key": stream_key,
                }
            )
            + "\n"
        )
    print(
        f"live_reshard acked_incr={acknowledged} counter_sum={counter_sum} "
        f"counter_keys={args.increments} "
        f"list_pushed={len(pushed)} list_popped={len(popped)} "
        f"list_remaining={len(remaining)} seed_keys={seeded}"
    )
    print(
        f"cluster_stream_migrate slot={key_slot(stream_key.encode())} "
        "entries=1 groups=1 pending=1 state=PASS"
    )


def counter_key(prefix, index):
    return f"{prefix}-{index}{{counter-{index}}}"


def stream_key_in_moved_slot():
    for index in range(100_000):
        tag = f"stream-reshard-{index}"
        key = f"cluster-stream{{{tag}}}"
        if key_slot(key.encode()) < 2048:
            return key
    raise RuntimeError("could not find a stream key in the first reshard range")


def assert_stream_state(client, key):
    entries = client.command(["XRANGE", key, "-", "+"])
    groups = client.command(["XINFO", "GROUPS", key])
    pending = client.command(["XPENDING", key, "workers"])
    if entries != [[b"1-0", [b"field", b"value"]]] or pending[0] != 1:
        raise SystemExit("grouped stream contents or pending state changed during migration")
    if len(groups) != 1:
        raise SystemExit("grouped stream group was lost during migration")
    group = dict(zip(groups[0][::2], groups[0][1::2]))
    if (
        group.get(b"name") != b"workers"
        or group.get(b"pending") != 1
        or group.get(b"last-delivered-id") != b"1-0"
    ):
        raise SystemExit("grouped stream metadata changed during migration")
    return entries, groups, pending


if __name__ == "__main__":
    main()
