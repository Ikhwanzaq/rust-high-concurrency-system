#!/usr/bin/env python3
"""Compare deterministic stream replies with Redis 7.4."""

import argparse
import socket


COMMANDS = [
    ["DEL", "stream"],
    ["XADD", "stream", "1-0", "f", "one", "g", "1"],
    ["XADD", "stream", "2-0", "f", "two", "g", "2"],
    ["XADD", "stream", "3-0", "f", "three", "g", "3"],
    ["XLEN", "stream"],
    ["XRANGE", "stream", "-", "+", "COUNT", "2"],
    ["XREVRANGE", "stream", "+", "-", "COUNT", "2"],
    ["XGROUP", "CREATE", "stream", "workers", "0-0"],
    ["XGROUP", "CREATECONSUMER", "stream", "workers", "consumer-1"],
    ["XREAD", "COUNT", "2", "STREAMS", "stream", "1-0"],
    ["XREADGROUP", "GROUP", "workers", "consumer-1", "COUNT", "2", "STREAMS", "stream", ">"],
    ["XPENDING", "stream", "workers"],
    ["XPENDING", "stream", "workers", "-", "+", "10"],
    ["XCLAIM", "stream", "workers", "consumer-2", "0", "1-0"],
    ["XPENDING", "stream", "workers"],
    ["XAUTOCLAIM", "stream", "workers", "consumer-3", "0", "0-0", "COUNT", "10"],
    ["XINFO", "STREAM", "stream"],
    ["XINFO", "GROUPS", "stream"],
    ["XINFO", "CONSUMERS", "stream", "workers"],
    ["XACK", "stream", "workers", "1-0", "2-0"],
    ["XTRIM", "stream", "MAXLEN", "=", "1"],
    ["XLEN", "stream"],
    ["XDEL", "stream", "3-0"],
    ["XLEN", "stream"],
    ["XADD", "stream", "3-0", "f", "three", "g", "3"],
    ["XADD", "stream", "not-an-id", "f", "bad"],
    ["XADD", "stream", "2-0", "f", "duplicate"],
]


def encode(command):
    parts = [f"*{len(command)}\r\n".encode()]
    for arg in command:
        value = arg.encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def read_reply(stream):
    line = stream.readline()
    if not line:
        raise RuntimeError("server closed before replying")
    tag = line[:1]
    raw = bytearray(line)
    if tag == b"$":
        size = int(line[1:-2])
        if size >= 0:
            body = stream.read(size + 2)
            if len(body) != size + 2:
                raise RuntimeError("truncated bulk reply")
            raw.extend(body)
    elif tag == b"*":
        size = int(line[1:-2])
        if size >= 0:
            for _ in range(size):
                raw.extend(read_reply(stream))
    elif tag not in (b"+", b"-", b":"):
        raise RuntimeError(f"unknown RESP tag: {tag!r}")
    return bytes(raw)


def normalize(command, reply):
    if command == ["XINFO", "STREAM", "stream"] and reply.startswith(b"*"):
        for field in (b"radix-tree-keys", b"radix-tree-nodes"):
            key = f"${len(field)}\r\n".encode() + field + b"\r\n"
            value_start = reply.index(key) + len(key)
            value_end = reply.index(b"\r\n", value_start) + 2
            reply = reply[:value_start] + b":0\r\n" + reply[value_end:]
    if command[:2] == ["XINFO", "CONSUMERS"] and reply.startswith(b"*"):
        for field in (b"idle", b"inactive"):
            key = f"${len(field)}\r\n".encode() + field + b"\r\n"
            search_from = 0
            while True:
                try:
                    field_start = reply.index(key, search_from)
                except ValueError:
                    break
                value_start = field_start + len(key)
                value_end = reply.index(b"\r\n", value_start) + 2
                reply = reply[:value_start] + b":0\r\n" + reply[value_end:]
                search_from = value_start + 4
    if command == ["XPENDING", "stream", "workers", "-", "+", "10"]:
        parts = reply.split(b"\r\n")
        if parts and parts[0].startswith(b"*"):
            rows = int(parts[0][1:])
            row_start = 1
            for _ in range(rows):
                if row_start + 5 >= len(parts) or parts[row_start] != b"*4":
                    break
                parts[row_start + 5] = b":0"
                row_start += 7
            reply = b"\r\n".join(parts)
    return reply


def connect(address):
    host, port = address.rsplit(":", 1)
    sock = socket.create_connection((host, int(port)), timeout=10)
    return sock, sock.makefile("rb")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", default="127.0.0.1:16379")
    parser.add_argument("--redis", default="127.0.0.1:16381")
    args = parser.parse_args()
    kvd, kvd_stream = connect(args.kvd)
    redis, redis_stream = connect(args.redis)
    try:
        for command in COMMANDS:
            request = encode(command)
            kvd.sendall(request)
            redis.sendall(request)
            actual = read_reply(kvd_stream)
            expected = read_reply(redis_stream)
            if normalize(command, actual) != normalize(command, expected):
                raise AssertionError(
                    f"{command!r}: kvd returned {actual!r}, Redis 7.4 returned {expected!r}"
                )
        print(f"stream differential: PASS ({len(COMMANDS)} TCP commands)")
    finally:
        kvd_stream.close()
        redis_stream.close()
        kvd.close()
        redis.close()


if __name__ == "__main__":
    main()
