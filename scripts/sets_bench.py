#!/usr/bin/env python3
"""Compare Set and full-keyspace scan workloads with Redis over RESP2."""

import argparse
import statistics
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor


class RespError(str):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=60)
        self.socket.settimeout(60)
        self.buffer = bytearray()

    def close(self):
        self.socket.close()

    def _line(self):
        while b"\r\n" not in self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        line, _, rest = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(rest)
        return bytes(line)

    def _read(self):
        while not self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        prefix = bytes(self.buffer[:1])
        del self.buffer[:1]
        if prefix in (b"+", b"-", b":"):
            line = self._line().decode()
            if prefix == b"-":
                return RespError(line)
            if prefix == b":":
                return int(line)
            return line
        if prefix in (b"$", b"*"):
            length = int(self._line())
            if length == -1:
                return None
            if prefix == b"$":
                while len(self.buffer) < length + 2:
                    chunk = self.socket.recv(65536)
                    if not chunk:
                        raise RuntimeError("server closed during a bulk reply")
                    self.buffer.extend(chunk)
                value = bytes(self.buffer[:length])
                del self.buffer[: length + 2]
                return value
            return [self._read() for _ in range(length)]
        raise RuntimeError(f"unexpected RESP2 prefix {prefix!r}")

    @staticmethod
    def encode(command):
        parts = [
            value if isinstance(value, bytes) else str(value).encode()
            for value in command
        ]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        return request

    def call(self, *command):
        self.socket.sendall(self.encode(command))
        return self._read()

    def pipeline(self, commands):
        request = bytearray()
        for command in commands:
            request.extend(self.encode(command))
        self.socket.sendall(request)
        return [self._read() for _ in commands]


def check_reply(reply):
    if isinstance(reply, RespError):
        raise RuntimeError(f"server returned an error: {reply}")


def run_parallel(address, operations, workers, pipeline, command, expected=None):
    barrier = threading.Barrier(workers + 1)
    start_event = threading.Event()

    def worker(worker_id):
        client = Client(address)
        start = operations * worker_id // workers
        end = operations * (worker_id + 1) // workers
        try:
            barrier.wait(timeout=60)
            if not start_event.wait(timeout=60):
                raise RuntimeError("benchmark start was not signaled")
            for offset in range(start, end, pipeline):
                commands = [command(index) for index in range(offset, min(offset + pipeline, end))]
                replies = client.pipeline(commands)
                for reply in replies:
                    check_reply(reply)
                    if expected is not None and (
                        not isinstance(reply, list) or len(reply) != expected
                    ):
                        raise RuntimeError(
                            f"unexpected result size: expected={expected} reply={reply!r}"
                        )
            return end - start
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(worker, worker_id) for worker_id in range(workers)]
        barrier.wait(timeout=60)
        started = time.perf_counter()
        start_event.set()
        completed = sum(future.result() for future in futures)
        elapsed = time.perf_counter() - started
    if completed != operations:
        raise RuntimeError(f"completed {completed} operations, expected {operations}")
    return operations / elapsed


def flush(address):
    client = Client(address)
    try:
        reply = client.call("FLUSHDB")
        if reply != "OK":
            raise RuntimeError(f"FLUSHDB failed: {reply!r}")
    finally:
        client.close()


def median_runs(addresses, rounds, workload):
    samples = {name: [] for name in addresses}
    for round_index in range(rounds):
        order = list(addresses)
        if round_index % 2:
            order.reverse()
        for name in order:
            flush(addresses[name])
            samples[name].append(workload(addresses[name]))
    return {name: statistics.median(values) for name, values in samples.items()}


def sadd_workload(mode, operations, workers, pipeline):
    def run(address):
        def command(index):
            if mode == "many-keys":
                return ("SADD", f"sets-bench:many:{index}", "member")
            return ("SADD", "sets-bench:hot", f"member:{index}")

        return run_parallel(address, operations, workers, pipeline, command)

    return run


def prepare_sinter(address):
    client = Client(address)
    try:
        for key, start in (("sets-bench:inter:a", 0), ("sets-bench:inter:b", 5_000)):
            for batch_start in range(start, start + 10_000, 500):
                members = [f"member:{index}" for index in range(batch_start, batch_start + 500)]
                reply = client.call("SADD", key, *members)
                if reply != 500:
                    raise RuntimeError(f"unexpected SADD count while preparing {key}: {reply!r}")
    finally:
        client.close()


def sinter_workload(address, operations, workers, pipeline):
    prepare_sinter(address)
    return run_parallel(
        address,
        operations,
        workers,
        pipeline,
        lambda _index: ("SINTER", "sets-bench:inter:a", "sets-bench:inter:b"),
        expected=5_000,
    )


def scan_all(address, expected_keys, count):
    client = Client(address)
    cursor = b"0"
    seen = set()
    try:
        while True:
            reply = client.call("SCAN", cursor, "COUNT", count)
            if (
                not isinstance(reply, list)
                or len(reply) != 2
                or not isinstance(reply[0], bytes)
                or not reply[0].isdigit()
                or not isinstance(reply[1], list)
            ):
                raise RuntimeError(f"invalid SCAN response: {reply!r}")
            cursor, keys = reply
            seen.update(keys)
            if cursor == b"0":
                break
    finally:
        client.close()
    if len(seen) != expected_keys:
        raise RuntimeError(f"SCAN returned {len(seen)} unique keys, expected {expected_keys}")


def fill_scan(address, count, workers, pipeline):
    def command(index):
        return ("SET", f"sets-bench:scan:{index:07}", "value")

    run_parallel(address, count, workers, pipeline, command)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    parser.add_argument("--operations", type=int, default=100_000)
    parser.add_argument("--sinter-operations", type=int, default=100)
    parser.add_argument("--scan-keys", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--pipeline", type=int, default=16)
    parser.add_argument("--sadd-rounds", type=int, default=5)
    parser.add_argument("--sinter-rounds", type=int, default=5)
    parser.add_argument("--scan-rounds", type=int, default=3)
    args = parser.parse_args()
    addresses = {"kvd": args.kvd, "redis": args.redis}

    for mode in ("many-keys", "hot-key"):
        medians = median_runs(
            addresses,
            args.sadd_rounds,
            sadd_workload(mode, args.operations, args.workers, args.pipeline),
        )
        print(
            f"SADD {mode}: operations/s "
            f"kvd={medians['kvd']:.0f} redis={medians['redis']:.0f}"
        )

    sinter_rates = {}
    for round_index in range(args.sinter_rounds):
        order = list(addresses)
        if round_index % 2:
            order.reverse()
        for name in order:
            flush(addresses[name])
            sinter_rates.setdefault(name, []).append(
                sinter_workload(
                    addresses[name],
                    args.sinter_operations,
                    args.workers,
                    args.pipeline,
                )
            )
    sinter_medians = {
        name: statistics.median(values) for name, values in sinter_rates.items()
    }
    print(
        "SINTER two 10k Sets: operations/s "
        f"kvd={sinter_medians['kvd']:.1f} redis={sinter_medians['redis']:.1f}"
    )

    scan_rates = {}
    for round_index in range(args.scan_rounds):
        order = list(addresses)
        if round_index % 2:
            order.reverse()
        for name in order:
            flush(addresses[name])
            fill_scan(addresses[name], args.scan_keys, args.workers, args.pipeline)
            started = time.perf_counter()
            scan_all(addresses[name], args.scan_keys, 1_000)
            scan_rates.setdefault(name, []).append(time.perf_counter() - started)
    scan_medians = {
        name: statistics.median(values) for name, values in scan_rates.items()
    }
    print(
        f"SCAN {args.scan_keys} keys: seconds "
        f"kvd={scan_medians['kvd']:.3f} redis={scan_medians['redis']:.3f}"
    )


if __name__ == "__main__":
    main()
