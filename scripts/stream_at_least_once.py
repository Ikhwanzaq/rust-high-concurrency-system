#!/usr/bin/env python3
"""Exercise stream consumer-group delivery over TCP with dropped batches."""

import argparse
import socket
import threading
import time


TOTAL = 20_000
PRODUCERS = 4
CONSUMERS = 6


def encode(command):
    parts = [f"*{len(command)}\r\n".encode()]
    for arg in command:
        value = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def read_reply(stream):
    line = stream.readline()
    if not line:
        raise ConnectionError("server closed the connection")
    tag = line[:1]
    if tag == b"+":
        return line[1:-2]
    if tag == b"-":
        raise RuntimeError(line[1:-2].decode(errors="replace"))
    if tag == b":":
        return int(line[1:-2])
    if tag == b"$":
        size = int(line[1:-2])
        if size < 0:
            return None
        value = stream.read(size + 2)
        if len(value) != size + 2:
            raise ConnectionError("truncated bulk reply")
        return value[:-2]
    if tag == b"*":
        size = int(line[1:-2])
        if size < 0:
            return None
        return [read_reply(stream) for _ in range(size)]
    raise RuntimeError(f"unknown RESP tag: {tag!r}")


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.address = (host, int(port))
        self.sock = None
        self.stream = None
        self.connect()

    def connect(self):
        self.close()
        self.sock = socket.create_connection(self.address, timeout=10)
        self.sock.settimeout(10)
        self.stream = self.sock.makefile("rb")

    def close(self):
        if self.stream:
            self.stream.close()
        if self.sock:
            self.sock.close()
        self.stream = None
        self.sock = None

    def command(self, *args):
        try:
            self.sock.sendall(encode(args))
            return read_reply(self.stream)
        except (ConnectionError, OSError):
            self.connect()
            raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--addr", default="127.0.0.1:16379")
    parser.add_argument("--count", type=int, default=TOTAL)
    args = parser.parse_args()
    total = args.count
    client = Client(args.addr)
    try:
        client.command("DEL", "stream:at-least-once")
        client.command("XGROUP", "CREATE", "stream:at-least-once", "workers", "0-0", "MKSTREAM")
    finally:
        client.close()

    lock = threading.Lock()
    produced = set()
    delivered = set()
    acked = set()
    duplicates = 0
    crashes = 0
    producer_done = threading.Event()
    start = time.monotonic()

    def add_delivered(ids):
        nonlocal duplicates
        with lock:
            for entry_id in ids:
                if entry_id in delivered:
                    duplicates += 1
                delivered.add(entry_id)

    def ack_entries(client, ids):
        if not ids:
            return
        acked_count = client.command("XACK", "stream:at-least-once", "workers", *ids)
        if acked_count:
            with lock:
                acked.update(ids)

    def produce(producer_id, amount):
        client = Client(args.addr)
        try:
            local = []
            for index in range(amount):
                entry_id = client.command(
                    "XADD",
                    "stream:at-least-once",
                    "*",
                    "producer",
                    producer_id,
                    "sequence",
                    index,
                )
                local.append(entry_id)
                if len(local) == 256:
                    with lock:
                        produced.update(local)
                    local.clear()
            with lock:
                produced.update(local)
        finally:
            client.close()

    per_producer = [total // PRODUCERS] * PRODUCERS
    for index in range(total % PRODUCERS):
        per_producer[index] += 1
    producers = [
        threading.Thread(target=produce, args=(index, amount), daemon=True)
        for index, amount in enumerate(per_producer)
    ]
    for thread in producers:
        thread.start()

    def consume(consumer_id):
        nonlocal crashes
        generation = 0
        client = Client(args.addr)
        batches = 0
        try:
            while True:
                with lock:
                    if len(acked) == total and producer_done.is_set():
                        return
                try:
                    reply = client.command(
                        "XREADGROUP",
                        "GROUP",
                        "workers",
                        f"consumer-{consumer_id}-{generation}",
                        "COUNT",
                        50,
                        "BLOCK",
                        100,
                        "STREAMS",
                        "stream:at-least-once",
                        ">",
                    )
                except (ConnectionError, OSError):
                    continue
                if not reply:
                    continue
                ids = [
                    entry[0]
                    for stream_reply in reply
                    for entry in stream_reply[1]
                ]
                if not ids:
                    continue
                batches += 1
                add_delivered(ids)
                if (batches + consumer_id) % 50 == 0:
                    client.close()
                    with lock:
                        crashes += 1
                    time.sleep(0.005)
                    generation += 1
                    client.connect()
                else:
                    ack_entries(client, ids)
        finally:
            client.close()

    def reap():
        client = Client(args.addr)
        cursor = b"0-0"
        try:
            while True:
                with lock:
                    if len(acked) == total and producer_done.is_set():
                        return
                try:
                    reply = client.command(
                        "XAUTOCLAIM",
                        "stream:at-least-once",
                        "workers",
                        "reaper",
                        200,
                        cursor,
                        "COUNT",
                        50,
                    )
                except (ConnectionError, OSError):
                    continue
                cursor = reply[0]
                ids = [entry[0] for entry in reply[1]]
                if ids:
                    add_delivered(ids)
                    ack_entries(client, ids)
                if cursor == b"0-0":
                    time.sleep(0.02)
        finally:
            client.close()

    consumers = [
        threading.Thread(target=consume, args=(index,), daemon=True)
        for index in range(CONSUMERS)
    ]
    reaper = threading.Thread(target=reap, daemon=True)
    for thread in consumers:
        thread.start()
    reaper.start()
    for thread in producers:
        thread.join()
    producer_done.set()

    deadline = time.monotonic() + 60
    for thread in consumers + [reaper]:
        thread.join(max(0, deadline - time.monotonic()))
    if any(thread.is_alive() for thread in consumers + [reaper]):
        raise RuntimeError("at-least-once consumers did not finish before timeout")
    elapsed = time.monotonic() - start

    client = Client(args.addr)
    try:
        pending = client.command("XPENDING", "stream:at-least-once", "workers")
    finally:
        client.close()
    if len(produced) != total or len(acked) != total or produced != acked or pending[0] != 0:
        raise AssertionError(
            f"produced={len(produced)} acked={len(acked)} pending={pending[0]} "
            f"duplicates={duplicates} crashes={crashes}"
        )
    if crashes == 0:
        raise AssertionError("no simulated connection drops occurred")
    print(
        f"stream_at_least_once produced={len(produced)} acked={len(acked)} "
        f"duplicates={duplicates} crashes={crashes} entries_per_sec={total / elapsed:.0f}"
    )


if __name__ == "__main__":
    main()
