#!/usr/bin/env python3
"""Compare pipelined RESP3 GET throughput with tracking on and off."""

import argparse
import concurrent.futures
import re
import socket
import threading
import time
import urllib.request


class Reader:
    def __init__(self, sock):
        self.sock = sock
        self.buffer = bytearray()

    def _read(self, size):
        while len(self.buffer) < size:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise RuntimeError("server closed connection")
            self.buffer.extend(chunk)
        result = bytes(self.buffer[:size])
        del self.buffer[:size]
        return result

    def _line(self):
        while b"\r\n" not in self.buffer:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise RuntimeError("server closed connection")
            self.buffer.extend(chunk)
        line, _, rest = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(rest)
        return line

    def reply(self):
        prefix = self._read(1)
        if prefix == b"$":
            length = int(self._line())
            if length < 0:
                return None
            return self._read(length + 2)[:-2]
        if prefix == b"*":
            length = int(self._line())
            if length < 0:
                return None
            return [self.reply() for _ in range(length)]
        if prefix == b"%":
            length = int(self._line())
            if length < 0:
                return None
            return {self.reply(): self.reply() for _ in range(length)}
        if prefix in (b"+", b"-", b":"):
            value = self._line()
            if prefix == b"-":
                raise RuntimeError(value.decode())
            return int(value) if prefix == b":" else value
        if prefix == b"_":
            self._line()
            return None
        raise RuntimeError(f"unexpected reply prefix: {prefix!r}")


def command(*args):
    parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
    return b"".join(
        (f"*{len(parts)}\r\n".encode(),)
        + tuple(f"${len(part)}\r\n".encode() + part + b"\r\n" for part in parts)
    )


def connect(address):
    host, port = address.rsplit(":", 1)
    return socket.create_connection((host, int(port)), timeout=30)


def preload(address, keys, pipeline):
    sock = connect(address)
    reader = Reader(sock)
    sock.sendall(command("HELLO", "3"))
    reader.reply()
    for offset in range(0, keys, pipeline):
        count = min(pipeline, keys - offset)
        sock.sendall(
            b"".join(
                command("SET", f"tracking-bench:{index}", "value")
                for index in range(offset, offset + count)
            )
        )
        for _ in range(count):
            reader.reply()
    sock.close()


def run_client(address, worker, requests, keys, pipeline, tracking, ready, release):
    sock = connect(address)
    reader = Reader(sock)
    handshake = command("HELLO", "3")
    if tracking:
        handshake += command("CLIENT", "TRACKING", "ON")
    sock.sendall(handshake)
    reader.reply()
    if tracking:
        reader.reply()
    completed = 0
    while completed < requests:
        count = min(pipeline, requests - completed)
        start = completed
        sock.sendall(
            b"".join(
                command(
                    "GET",
                    f"tracking-bench:{((start + index) * 104729 + worker) % keys}",
                )
                for index in range(count)
            )
        )
        for _ in range(count):
            value = reader.reply()
            if value != b"value":
                raise RuntimeError(f"unexpected GET value {value!r}")
        completed += count
    ready.wait()
    release.wait()
    sock.close()
    return completed


def metric_values(endpoint):
    try:
        with urllib.request.urlopen(f"http://{endpoint}/metrics", timeout=2) as response:
            body = response.read().decode()
        result = {}
        for metric in ("client_tracking_tracked_keys", "client_tracking_table_bytes"):
            match = re.search(rf"^(?:kv_)?{metric}\s+([0-9.eE+-]+)$", body, re.MULTILINE)
            if match:
                result[metric] = int(float(match.group(1)))
        return result
    except Exception:
        return {}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--addr", default="127.0.0.1:6390")
    parser.add_argument("--metrics", default="127.0.0.1:9123")
    parser.add_argument("--conns", type=int, default=50)
    parser.add_argument("--requests", type=int, default=1_000_000)
    parser.add_argument("--keys", type=int, default=100_000)
    parser.add_argument("--pipeline", type=int, default=16)
    parser.add_argument("--no-tracking", action="store_true")
    args = parser.parse_args()
    preload(args.addr, args.keys, args.pipeline)
    per_client = [args.requests // args.conns] * args.conns
    for index in range(args.requests % args.conns):
        per_client[index] += 1
    start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.conns) as pool:
        ready = threading.Barrier(args.conns + 1, timeout=30)
        release = threading.Barrier(args.conns + 1, timeout=30)
        tasks = [
            pool.submit(
                run_client,
                args.addr,
                worker,
                requests,
                args.keys,
                args.pipeline,
                not args.no_tracking,
                ready,
                release,
            )
            for worker, requests in enumerate(per_client)
        ]
        ready.wait()
        elapsed = time.perf_counter() - start
        metrics = metric_values(args.metrics)
        release.wait()
        results = [task.result() for task in tasks]
    print(
        "tracking GET benchmark: "
        f"tracking={'off' if args.no_tracking else 'on'} "
        f"requests={sum(results)} conns={args.conns} pipeline={args.pipeline} "
        f"keys={args.keys} ops_per_sec={sum(results) / elapsed:.0f} "
        f"tracked_keys={metrics.get('client_tracking_tracked_keys', -1)} "
        f"table_bytes={metrics.get('client_tracking_table_bytes', -1)}"
    )


if __name__ == "__main__":
    main()
