#!/usr/bin/env python3
"""Compare fixed sorted-set command replies byte-for-byte with Redis 7.4."""

import argparse
import socket


COMMANDS = [
    ["FLUSHDB"],
    ["ZADD", "z", "0.1", "a", "1e20", "b", "-inf", "c", "+inf", "d"],
    ["ZADD", "lex", "0", "a", "0", "b", "0", "c", "0", "d", "0", "e"],
    ["ZADD", "z", "NX", "0.2", "a", "2", "e"],
    ["ZADD", "z", "GT", "CH", "0.15", "a", "5", "e"],
    ["ZADD", "z", "INCR", "0.3", "a"],
    ["ZINCRBY", "z", "0.1", "a"],
    ["ZCARD", "z"],
    ["ZSCORE", "z", "a"],
    ["ZMSCORE", "z", "a", "missing"],
    ["ZRANK", "z", "a", "WITHSCORE"],
    ["ZREVRANK", "z", "e"],
    ["ZCOUNT", "z", "(0.1", "+inf"],
    ["ZLEXCOUNT", "z", "-", "+"],
    ["ZRANGE", "z", "0", "-1", "WITHSCORES"],
    ["ZRANGE", "z", "+inf", "-inf", "BYSCORE", "REV", "LIMIT", "0", "2"],
    ["ZRANGE", "lex", "[a", "[z", "BYLEX"],
    ["ZRANGEBYSCORE", "z", "(0.1", "+inf", "WITHSCORES", "LIMIT", "0", "2"],
    ["ZREVRANGEBYSCORE", "z", "+inf", "-inf", "WITHSCORES"],
    ["ZRANGEBYLEX", "lex", "-", "+", "LIMIT", "1", "2"],
    ["ZREVRANGEBYLEX", "lex", "+", "-", "LIMIT", "0", "2"],
    ["ZREVRANGE", "z", "0", "1", "WITHSCORES"],
    ["ZADD", "z", "NX", "GT", "1", "bad"],
    ["ZADD", "z", "INCR", "1", "x", "2", "y"],
    ["ZREMRANGEBYSCORE", "z", "(0.1", "0.3"],
    ["ZREMRANGEBYRANK", "z", "0", "0"],
    ["ZREMRANGEBYLEX", "z", "-", "+"],
    ["ZPOPMIN", "z", "2"],
    ["ZPOPMAX", "z"],
    ["ZADD", "pop:min:no-count", "1", "a", "2", "b"],
    ["ZPOPMIN", "pop:min:no-count"],
    ["ZADD", "pop:max:no-count", "1", "a", "2", "b"],
    ["ZPOPMAX", "pop:max:no-count"],
    ["ZADD", "pop:min:one", "1", "a", "2", "b"],
    ["ZPOPMIN", "pop:min:one", "1"],
    ["ZADD", "pop:max:one", "1", "a", "2", "b"],
    ["ZPOPMAX", "pop:max:one", "1"],
    ["ZADD", "pop:min:three", "1", "a", "2", "b", "3", "c", "4", "d"],
    ["ZPOPMIN", "pop:min:three", "3"],
    ["ZADD", "pop:max:three", "1", "a", "2", "b", "3", "c", "4", "d"],
    ["ZPOPMAX", "pop:max:three", "3"],
    ["ZADD", "pop:min:large", "1", "a", "2", "b"],
    ["ZPOPMIN", "pop:min:large", "5"],
    ["ZADD", "pop:max:large", "1", "a", "2", "b"],
    ["ZPOPMAX", "pop:max:large", "5"],
    ["ZADD", "pop:min:zero", "1", "a", "2", "b"],
    ["ZPOPMIN", "pop:min:zero", "0"],
    ["ZADD", "pop:max:zero", "1", "a", "2", "b"],
    ["ZPOPMAX", "pop:max:zero", "0"],
    ["ZPOPMIN", "pop:min:missing"],
    ["ZPOPMAX", "pop:max:missing"],
    ["ZADD", "pop:min:negative", "1", "a"],
    ["ZPOPMIN", "pop:min:negative", "-1"],
    ["ZADD", "pop:max:negative", "1", "a"],
    ["ZPOPMAX", "pop:max:negative", "-1"],
    ["SET", "pop:min:wrongtype", "value"],
    ["ZPOPMIN", "pop:min:wrongtype"],
    ["SET", "pop:max:wrongtype", "value"],
    ["ZPOPMAX", "pop:max:wrongtype"],
    ["ZADD", "blocking:min", "1", "member"],
    ["BZPOPMIN", "blocking:min", "0.1"],
    ["ZADD", "blocking:max", "1", "member"],
    ["BZPOPMAX", "blocking:max", "0.1"],
    ["ZREM", "z", "a", "b", "c", "d", "e"],
    ["TYPE", "z"],
    ["SET", "string", "value"],
    ["ZCARD", "string"],
    ["MULTI"],
    ["ZADD", "tx", "1", "one"],
    ["ZCARD", "tx"],
    ["EXEC"],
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


def connect(address):
    host, port = address.rsplit(":", 1)
    sock = socket.create_connection((host, int(port)), timeout=10)
    return sock, sock.makefile("rb")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", default="127.0.0.1:16379")
    parser.add_argument("--redis", default="127.0.0.1:16380")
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
            if actual != expected:
                raise AssertionError(
                    f"{command!r}: kvd returned {actual!r}, Redis 7.4 returned {expected!r}"
                )
        print(f"sorted-set differential: PASS ({len(COMMANDS)} TCP commands)")
    finally:
        kvd_stream.close()
        redis_stream.close()
        kvd.close()
        redis.close()


if __name__ == "__main__":
    main()
