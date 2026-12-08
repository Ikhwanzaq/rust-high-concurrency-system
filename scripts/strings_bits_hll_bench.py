#!/usr/bin/env python3
"""P16 throughput comparison for string bitmap and HyperLogLog workloads."""

import argparse
import statistics
import socket
import threading
import time


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=30)
        self.socket.settimeout(30)
        self.buffer = bytearray()

    def _line(self):
        while b"\r\n" not in self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the benchmark connection")
            self.buffer.extend(chunk)
        line, _, rest = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(rest)
        return bytes(line)

    def _read(self):
        while not self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed during a benchmark reply")
            self.buffer.extend(chunk)
        prefix = bytes(self.buffer[:1])
        del self.buffer[:1]
        if prefix in (b"+", b"-", b":"):
            line = self._line()
            if prefix == b"-":
                raise RuntimeError(line.decode())
            return int(line) if prefix == b":" else line
        if prefix == b"$":
            length = int(self._line())
            if length == -1:
                return None
            while len(self.buffer) < length + 2:
                chunk = self.socket.recv(65536)
                if not chunk:
                    raise RuntimeError("server closed during a bulk benchmark reply")
                self.buffer.extend(chunk)
            value = bytes(self.buffer[:length])
            del self.buffer[: length + 2]
            return value
        if prefix == b"*":
            return [self._read() for _ in range(int(self._line()))]
        raise RuntimeError(f"unexpected RESP2 prefix {prefix!r}")

    def send(self, commands):
        payload = bytearray()
        for command in commands:
            args = [
                value if isinstance(value, bytes) else str(value).encode()
                for value in command
            ]
            payload.extend(f"*{len(args)}\r\n".encode())
            for arg in args:
                payload.extend(f"${len(arg)}\r\n".encode())
                payload.extend(arg)
                payload.extend(b"\r\n")
        self.socket.sendall(payload)

    def call(self, *args):
        self.send([args])
        return self._read()

    def close(self):
        self.socket.close()


def parallel_measure(address, make_command, operations, connections, pipeline):
    clients = [Client(address) for _ in range(connections)]
    counts = [operations // connections] * connections
    for index in range(operations % connections):
        counts[index] += 1
    barrier = threading.Barrier(connections + 1)
    failures = []

    def worker(client, worker_index, count):
        try:
            barrier.wait()
            cursor = sum(counts[:worker_index])
            while count:
                batch_size = min(count, pipeline)
                commands = [
                    make_command(cursor + offset) for offset in range(batch_size)
                ]
                client.send(commands)
                for _ in commands:
                    client._read()
                cursor += batch_size
                count -= batch_size
        except Exception as error:  # surfaced after the workers join
            failures.append(error)

    threads = [
        threading.Thread(target=worker, args=(client, index, count))
        for index, (client, count) in enumerate(zip(clients, counts))
    ]
    for thread in threads:
        thread.start()
    started = time.perf_counter()
    barrier.wait()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - started
    for client in clients:
        client.close()
    if failures:
        raise failures[0]
    return operations / elapsed


def setup(address):
    client = Client(address)
    client.call("FLUSHDB")
    client.call("SET", "bench:bitmap", bytes(1024 * 1024))
    for name in ("single", "union:a", "union:b", "union:c"):
        key = f"bench:hll:{name}"
        for start in range(0, 3_000, 1_000):
            client.call(
                "PFADD",
                key,
                *[f"{name}:{index}" for index in range(start, start + 1_000)],
            )
    client.close()


def run_server(address, runs, connections, pipeline):
    setup(address)
    workloads = (
        (
            "SETBIT/GETBIT",
            50_000,
            lambda index: (
                "SETBIT",
                "bench:bitmap",
                index % (1024 * 1024 * 8),
                index & 1,
            )
            if index % 2 == 0
            else ("GETBIT", "bench:bitmap", index % (1024 * 1024 * 8)),
        ),
        (
            "BITCOUNT 1MiB",
            2_000,
            lambda _index: ("BITCOUNT", "bench:bitmap"),
        ),
        (
            "PFADD",
            10_000,
            lambda index: ("PFADD", f"bench:hll:add:{index // 10_000}", f"add:{index}"),
        ),
        (
            "PFCOUNT single",
            20_000,
            lambda _index: ("PFCOUNT", "bench:hll:single"),
        ),
        (
            "PFCOUNT 3-key union",
            20_000,
            lambda _index: (
                "PFCOUNT",
                "bench:hll:union:a",
                "bench:hll:union:b",
                "bench:hll:union:c",
            ),
        ),
    )
    results = {}
    for label, operations, command in workloads:
        samples = []
        for run in range(runs):
            if label == "PFADD":
                reset = Client(address)
                reset.call("DEL", f"bench:hll:add:{run}")
                reset.close()
            samples.append(
                parallel_measure(
                    address,
                    lambda index, command=command, run=run: (
                        ("PFADD", f"bench:hll:add:{run}", f"add:{index}")
                        if label == "PFADD"
                        else command(index)
                    ),
                    operations,
                    connections,
                    pipeline,
                )
            )
        results[label] = statistics.median(samples)
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--connections", type=int, default=8)
    parser.add_argument("--pipeline", type=int, default=16)
    args = parser.parse_args()
    kvd = run_server(args.kvd, args.runs, args.connections, args.pipeline)
    redis = run_server(args.redis, args.runs, args.connections, args.pipeline)
    print(f"P{args.pipeline} median-of-{args.runs} throughput (ops/s)")
    print("| Workload | KVD | Redis 7.4 |")
    print("|---|---:|---:|")
    for label, _operations, _command in (
        ("SETBIT/GETBIT", 0, None),
        ("BITCOUNT 1MiB", 0, None),
        ("PFADD", 0, None),
        ("PFCOUNT single", 0, None),
        ("PFCOUNT 3-key union", 0, None),
    ):
        print(f"| {label} | {kvd[label]:,.0f} | {redis[label]:,.0f} |")


if __name__ == "__main__":
    main()
