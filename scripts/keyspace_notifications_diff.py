#!/usr/bin/env python3
"""Compare keyspace notification frames and CONFIG replies with Redis 7.4."""

import argparse
import socket
import time


PATTERN = b"__key*__:*"
FLAGS = ("KEA", "KEAmn", "Kx", "El", "")


class RedisError(Exception):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=10)
        self.socket.settimeout(10)
        self.buffer = bytearray()

    def close(self):
        self.socket.close()

    def call(self, *args):
        parts = [value if isinstance(value, bytes) else str(value).encode() for value in args]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.socket.sendall(request)
        reply = self.read()
        if reply is None:
            raise RuntimeError("server closed before replying")
        return reply

    def read(self):
        while True:
            parsed = parse_reply(self.buffer)
            if parsed is not None:
                value, end, raw = parsed
                del self.buffer[:end]
                return value, raw
            try:
                chunk = self.socket.recv(65536)
            except TimeoutError:
                return None
            if not chunk:
                raise RuntimeError("server closed while reading a reply")
            self.buffer.extend(chunk)

    def drain(self):
        previous_timeout = self.socket.gettimeout()
        self.socket.settimeout(0.025)
        frames = []
        deadline = time.monotonic() + 0.1
        try:
            while time.monotonic() < deadline:
                self.socket.settimeout(max(0.001, deadline - time.monotonic()))
                frame = self.read()
                if frame is None:
                    break
                value, raw = frame
                if not isinstance(value, list) or len(value) != 4:
                    raise RuntimeError(f"unexpected subscriber frame: {value!r}")
                frames.append(raw)
        finally:
            self.socket.settimeout(previous_timeout)
        return frames


def parse_reply(buf, pos=0):
    if len(buf) <= pos:
        return None
    tag = buf[pos : pos + 1]
    line_end = buf.find(b"\r\n", pos + 1)
    if line_end < 0:
        return None
    line = bytes(buf[pos + 1 : line_end])
    body_start = line_end + 2
    raw_end = body_start

    if tag == b"+":
        value = line
    elif tag == b"-":
        value = RedisError(line.decode(errors="replace"))
    elif tag == b":":
        value = int(line)
    elif tag == b"$":
        size = int(line)
        if size < 0:
            value = None
        else:
            raw_end = body_start + size + 2
            if len(buf) < raw_end:
                return None
            value = bytes(buf[body_start : body_start + size])
    elif tag in (b"*", b">"):
        size = int(line)
        if size < 0:
            value = None
        else:
            values = []
            raw_end = body_start
            for _ in range(size):
                parsed = parse_reply(buf, raw_end)
                if parsed is None:
                    return None
                child, raw_end, _ = parsed
                values.append(child)
            value = values
    else:
        raise RuntimeError(f"unsupported RESP tag: {tag!r}")

    return value, raw_end, bytes(buf[pos:raw_end])


class Differential:
    def __init__(self, kvd, redis, kvd_subscriber, redis_subscriber, config):
        self.kvd = kvd
        self.redis = redis
        self.kvd_subscriber = kvd_subscriber
        self.redis_subscriber = redis_subscriber
        self.config = config
        self.commands = 0
        self.event_frames = 0

    def compare(self, label, *args):
        try:
            kvd_reply, kvd_raw = self.kvd.call(*args)
        except Exception as error:
            raise RuntimeError(
                f"{self.config}: {label} failed on KVD for {args!r}: {error}"
            ) from error
        try:
            redis_reply, redis_raw = self.redis.call(*args)
        except Exception as error:
            raise RuntimeError(
                f"{self.config}: {label} failed on Redis for {args!r}: {error}"
            ) from error
        if isinstance(kvd_reply, RedisError) != isinstance(redis_reply, RedisError):
            raise AssertionError(
                f"{self.config}: {label} error status differs: "
                f"KVD={kvd_reply!r} Redis={redis_reply!r}"
            )
        if not isinstance(kvd_reply, RedisError) and kvd_raw != redis_raw:
            raise AssertionError(
                f"{self.config}: {label} successful replies differ: "
                f"KVD={kvd_raw!r} Redis={redis_raw!r}"
            )
        self.commands += 1
        left_events = self.kvd_subscriber.drain()
        right_events = self.redis_subscriber.drain()
        if left_events != right_events:
            raise AssertionError(
                f"{self.config}: {label} events differ: "
                f"KVD={left_events!r} Redis={right_events!r}"
            )
        self.event_frames += len(left_events)


def run_corpus(diff, prefix):
    k = lambda suffix: f"{prefix}{suffix}"
    commands = [
        ("GET miss", ("GET", k("missing"))),
        ("EXISTS miss", ("EXISTS", k("missing:exists"))),
        ("TTL miss", ("TTL", k("missing:ttl"))),
        ("HGET miss", ("HGET", k("missing:hash"), "field")),
        ("LRANGE miss", ("LRANGE", k("missing:list"), "0", "-1")),
        ("SET", ("SET", k("string"), "one")),
        ("SET NX no-op", ("SET", k("string"), "ignored", "NX")),
        ("SET GET miss", ("SET", k("set-get"), "value", "GET")),
        ("SET XX GET miss", ("SET", k("set-xx-get"), "value", "XX", "GET")),
        ("APPEND", ("APPEND", k("string"), ":tail")),
        ("SETRANGE", ("SETRANGE", k("string"), "0", "S")),
        ("GETSET miss", ("GETSET", k("getset-missing"), "value")),
        ("GETSET", ("GETSET", k("string"), "replaced")),
        ("SETNX", ("SETNX", k("setnx"), "value")),
        ("MSET", ("MSET", k("mset:a"), "one", k("mset:b"), "two")),
        ("MSETNX no-op", ("MSETNX", k("mset:a"), "x", k("mset:c"), "three")),
        ("MSETNX", ("MSETNX", k("mset:c"), "three", k("mset:d"), "four")),
        ("INCR", ("INCR", k("counter"))),
        ("INCRBY", ("INCRBY", k("counter"), "3")),
        ("DECRBY", ("DECRBY", k("counter"), "2")),
        ("INCRBYFLOAT", ("INCRBYFLOAT", k("float"), "0.5")),
        ("GETDEL setup", ("SET", k("getdel"), "value")),
        ("GETDEL", ("GETDEL", k("getdel"))),
        ("GETDEL miss", ("GETDEL", k("getdel-missing"))),
        ("SETEX", ("SETEX", k("setex"), "60", "value")),
        ("PSETEX", ("PSETEX", k("psetex"), "60000", "value")),
        ("GETEX EX setup", ("SET", k("getex"), "value")),
        ("GETEX EX", ("GETEX", k("getex"), "EX", "60")),
        ("GETEX PERSIST", ("GETEX", k("getex"), "PERSIST")),
        ("GETEX miss", ("GETEX", k("getex-missing"))),
        ("SET expiry", ("SET", k("expiry"), "value")),
        ("EXPIRE", ("EXPIRE", k("expiry"), "60")),
        ("PERSIST", ("PERSIST", k("expiry"))),
        ("EXPIRE again", ("EXPIRE", k("expiry"), "60")),
        ("DEL", ("DEL", k("expiry"))),
        ("wrong-type setup", ("SET", k("wrong-type"), "value")),
        ("wrong-type failure", ("LPUSH", k("wrong-type"), "item")),
        ("invalid SET failure", ("SET", k("string"), "invalid", "NX", "XX")),
        ("HSET", ("HSET", k("hash"), "field", "value")),
        ("HSET same value", ("HSET", k("hash"), "field", "value")),
        ("HSETNX no-op", ("HSETNX", k("hash"), "field", "ignored")),
        ("HINCRBY", ("HINCRBY", k("hash"), "count", "1")),
        ("HINCRBYFLOAT", ("HINCRBYFLOAT", k("hash"), "float", "1.25")),
        ("HDEL final fields", ("HDEL", k("hash"), "field", "count", "float")),
        ("RPUSH", ("RPUSH", k("list"), "a", "b", "c")),
        ("LPOP", ("LPOP", k("list"))),
        ("LSET", ("LSET", k("list"), "0", "changed")),
        ("LTRIM no-op", ("LTRIM", k("list"), "0", "-1")),
        ("LREM", ("LREM", k("list"), "0", "changed")),
        ("LTRIM empties list", ("LTRIM", k("list"), "1", "0")),
        ("LINSERT setup", ("RPUSH", k("linsert"), "before", "after")),
        ("LINSERT", ("LINSERT", k("linsert"), "BEFORE", "after", "inserted")),
        ("LMPOP setup", ("RPUSH", k("lmpop"), "one", "two")),
        ("LMPOP", ("LMPOP", "1", k("lmpop"), "LEFT", "COUNT", "2")),
        ("BLMPOP setup", ("RPUSH", k("blmpop"), "one", "two")),
        ("BLMPOP", ("BLMPOP", "0", "1", k("blmpop"), "RIGHT", "COUNT", "2")),
        ("LPUSHX missing", ("LPUSHX", k("list-missing"), "ignored")),
        ("LPUSH", ("LPUSH", k("list:push"), "a", "b")),
        ("LPUSHX", ("LPUSHX", k("list:push"), "c")),
        ("RPUSHX", ("RPUSHX", k("list:push"), "d")),
        ("RPOP", ("RPOP", k("list:push"))),
        ("BLPOP setup", ("RPUSH", k("list:blpop"), "value")),
        ("BLPOP", ("BLPOP", k("list:blpop"), "0.1")),
        ("BRPOP setup", ("RPUSH", k("list:brpop"), "value")),
        ("BRPOP", ("BRPOP", k("list:brpop"), "0.1")),
        ("LMOVE source", ("LPUSH", k("move-src"), "value")),
        ("LMOVE", ("LMOVE", k("move-src"), k("move-dst"), "LEFT", "RIGHT")),
        ("LMOVE same-key setup", ("LPUSH", k("move-same"), "a", "b")),
        ("LMOVE same key", ("LMOVE", k("move-same"), k("move-same"), "LEFT", "RIGHT")),
        ("BLMOVE source", ("LPUSH", k("blocking-move-src"), "value")),
        (
            "BLMOVE",
            (
                "BLMOVE",
                k("blocking-move-src"),
                k("blocking-move-dst"),
                "LEFT",
                "RIGHT",
                "0.1",
            ),
        ),
        ("BLMOVE same-key setup", ("RPUSH", k("blocking-move-same"), "a", "b")),
        (
            "BLMOVE same key",
            (
                "BLMOVE",
                k("blocking-move-same"),
                k("blocking-move-same"),
                "LEFT",
                "RIGHT",
                "0.1",
            ),
        ),
        ("SADD", ("SADD", k("set:a"), "a", "b")),
        ("SADD no-op", ("SADD", k("set:a"), "a")),
        ("SREM no-op", ("SREM", k("set:a"), "missing")),
        ("SADD peer", ("SADD", k("set:b"), "b", "c")),
        ("SINTERSTORE empty", ("SINTERSTORE", k("set:empty"), k("missing:a"), k("missing:b"))),
        ("SADD empty destination", ("SADD", k("set:empty-dest"), "member")),
        (
            "SINTERSTORE deletes empty destination",
            ("SINTERSTORE", k("set:empty-dest"), k("missing:a"), k("missing:b")),
        ),
        ("SINTERSTORE", ("SINTERSTORE", k("set:inter"), k("set:a"), k("set:b"))),
        ("SUNIONSTORE", ("SUNIONSTORE", k("set:union"), k("set:a"), k("set:b"))),
        ("SUNIONSTORE missing source", ("SUNIONSTORE", k("set:union:missing"), k("missing:union"))),
        ("SDIFFSTORE", ("SDIFFSTORE", k("set:diff"), k("set:a"), k("set:b"))),
        ("SDIFFSTORE missing source", ("SDIFFSTORE", k("set:diff:missing"), k("missing:diff"))),
        ("SMOVE", ("SMOVE", k("set:a"), k("set:c"), "a")),
        ("SPOP", ("SPOP", k("set:c"))),
        ("ZADD", ("ZADD", k("zset"), "1", "one", "2", "two")),
        ("ZADD no-op", ("ZADD", k("zset"), "1", "one")),
        ("ZREM no-op", ("ZREM", k("zset"), "missing")),
        ("ZINCRBY no-op", ("ZINCRBY", k("zset"), "0", "one")),
        ("ZINCRBY", ("ZINCRBY", k("zset"), "1", "one")),
        ("ZPOPMIN", ("ZPOPMIN", k("zset"), "1")),
        ("BZPOPMIN setup", ("ZADD", k("bzset"), "1", "one")),
        ("BZPOPMIN", ("BZPOPMIN", k("bzset"), "0.1")),
        ("ZREMRANGEBYSCORE", ("ZREMRANGEBYSCORE", k("zset"), "-inf", "+inf")),
        ("ZPOPMAX setup", ("ZADD", k("zset:popmax"), "1", "one")),
        ("ZPOPMAX", ("ZPOPMAX", k("zset:popmax"), "1")),
        ("ZMPOP setup", ("ZADD", k("zset:mpop"), "1", "one", "2", "two")),
        ("ZMPOP", ("ZMPOP", "1", k("zset:mpop"), "MIN", "COUNT", "2")),
        ("BZMPOP setup", ("ZADD", k("zset:bmpop"), "1", "one", "2", "two")),
        ("BZMPOP", ("BZMPOP", "0", "1", k("zset:bmpop"), "MAX", "COUNT", "2")),
        ("ZUNIONSTORE source A", ("ZADD", k("zset:union:a"), "1", "one", "2", "shared")),
        ("ZUNIONSTORE source B", ("ZADD", k("zset:union:b"), "2", "shared", "3", "two")),
        (
            "ZUNIONSTORE",
            ("ZUNIONSTORE", k("zset:union:dst"), "2", k("zset:union:a"), k("zset:union:b")),
        ),
        (
            "ZINTERSTORE",
            ("ZINTERSTORE", k("zset:inter:dst"), "2", k("zset:union:a"), k("zset:union:b")),
        ),
        (
            "ZDIFFSTORE",
            ("ZDIFFSTORE", k("zset:diff:dst"), "2", k("zset:union:a"), k("zset:union:b")),
        ),
        ("ZRANGESTORE", ("ZRANGESTORE", k("zset:range:dst"), k("zset:union:dst"), "0", "-1")),
        ("ZINTERSTORE empty destination", ("ZADD", k("zset:empty:dst"), "1", "old")),
        (
            "ZINTERSTORE deletes empty destination",
            ("ZINTERSTORE", k("zset:empty:dst"), "1", k("missing:zset")),
        ),
        ("ZREMRANGEBYRANK", ("ZREMRANGEBYRANK", k("zset"), "0", "-1")),
        ("ZADD lex set", ("ZADD", k("zset:lex"), "0", "a", "0", "b")),
        ("ZREMRANGEBYLEX", ("ZREMRANGEBYLEX", k("zset:lex"), "[a", "[b")),
        ("SET bitmap", ("SET", k("bitmap"), b"\x01")),
        ("SETBIT", ("SETBIT", k("setbit"), "9", "1")),
        ("BITOP", ("BITOP", "OR", k("bitmap:out"), k("bitmap"))),
        ("BITOP missing source", ("BITOP", "OR", k("bitmap:empty"), k("bitmap:missing"))),
        ("BITFIELD", ("BITFIELD", k("bitfield"), "SET", "u8", "1", "1")),
        ("BITFIELD GET missing", ("BITFIELD", k("bitfield:missing"), "GET", "u8", "1")),
        ("PFADD", ("PFADD", k("hll"), "member")),
        ("PFADD no-op", ("PFADD", k("hll"), "member")),
        ("PFMERGE", ("PFMERGE", k("hll:merged"), k("hll"))),
        ("PFMERGE no-op", ("PFMERGE", k("hll:merged"), k("hll"))),
        ("PFMERGE missing source", ("PFMERGE", k("hll:merged"), k("hll:missing"))),
        ("PFDEBUG representation change", ("PFDEBUG", "TODENSE", k("hll"))),
        ("HRANDFIELD setup", ("HSET", k("random:hash"), "field", "value")),
        ("HRANDFIELD", ("HRANDFIELD", k("random:hash"), "1", "WITHVALUES")),
        ("ZRANDMEMBER", ("ZRANDMEMBER", k("zset:union:dst"), "1", "WITHSCORES")),
        ("SORT setup", ("RPUSH", k("sort:list"), "3", "1", "2")),
        ("SORT BY weight", ("SET", k("sort:weight:1"), "2")),
        ("SORT BY weight", ("SET", k("sort:weight:2"), "1")),
        (
            "SORT BY/GET",
            ("SORT", k("sort:list"), "BY", k("sort:weight:*"), "GET", "#"),
        ),
        (
            "SORT STORE",
            ("SORT", k("sort:list"), "BY", k("sort:weight:*"), "STORE", k("sort:dst")),
        ),
        ("SORT STORE empty destination", ("RPUSH", k("sort:empty:dst"), "old")),
        ("SORT STORE deletes empty destination", ("SORT", k("missing:sort"), "STORE", k("sort:empty:dst"))),
        ("RENAME setup", ("SET", k("rename:src"), "value")),
        ("RENAME", ("RENAME", k("rename:src"), k("rename:dst"))),
        ("RENAMENX setup", ("SET", k("renamenx:src"), "value")),
        ("RENAMENX", ("RENAMENX", k("renamenx:src"), k("renamenx:dst"))),
        ("RENAMENX no-op setup", ("SET", k("renamenx:src2"), "value")),
        ("RENAMENX no-op", ("RENAMENX", k("renamenx:src2"), k("renamenx:dst"))),
        ("XADD", ("XADD", k("stream"), "1-0", "field", "one")),
        ("XTRIM", ("XTRIM", k("stream"), "MAXLEN", "=", "0")),
        ("XADD group entry", ("XADD", k("stream"), "2-0", "field", "two")),
        ("XGROUP CREATE", ("XGROUP", "CREATE", k("stream"), "g", "0-0")),
        (
            "XREADGROUP consumer creation",
            ("XREADGROUP", "GROUP", "g", "reader", "STREAMS", k("stream"), ">"),
        ),
        ("XCLAIM consumer creation", ("XCLAIM", k("stream"), "g", "claimer", "0", "2-0")),
        (
            "XAUTOCLAIM consumer creation",
            ("XAUTOCLAIM", k("stream"), "g", "auto", "0", "0-0", "COUNT", "10"),
        ),
        ("XGROUP SETID", ("XGROUP", "SETID", k("stream"), "g", "2-0")),
        ("XGROUP CREATECONSUMER", ("XGROUP", "CREATECONSUMER", k("stream"), "g", "explicit")),
        ("XGROUP DELCONSUMER", ("XGROUP", "DELCONSUMER", k("stream"), "g", "explicit")),
        ("XACK", ("XACK", k("stream"), "g", "2-0")),
        ("XGROUP DESTROY", ("XGROUP", "DESTROY", k("stream"), "g")),
        (
            "XGROUP CREATE MKSTREAM",
            ("XGROUP", "CREATE", k("stream:new"), "g", "$", "MKSTREAM"),
        ),
        ("XADD empty-read stream", ("XADD", k("stream:empty-read"), "1-0", "field", "value")),
        (
            "XGROUP CREATE at latest",
            ("XGROUP", "CREATE", k("stream:empty-read"), "g", "$"),
        ),
        (
            "XREADGROUP empty read creates consumer",
            (
                "XREADGROUP",
                "GROUP",
                "g",
                "empty-reader",
                "STREAMS",
                k("stream:empty-read"),
                ">",
            ),
        ),
        (
            "XREADGROUP blocking empty read creates consumer",
            (
                "XREADGROUP",
                "GROUP",
                "g",
                "blocking-empty-reader",
                "BLOCK",
                "1",
                "STREAMS",
                k("stream:empty-read"),
                ">",
            ),
        ),
        ("UNLINK", ("UNLINK", k("mset:b"), k("mset:d"))),
        ("FLUSHDB", ("FLUSHDB",)),
        ("FLUSHALL", ("FLUSHALL",)),
    ]
    for label, command in commands:
        diff.compare(label, *command)

    diff.compare("MULTI", "MULTI")
    diff.compare("MULTI SET", "SET", k("txn:string"), "value")
    diff.compare("MULTI HSET", "HSET", k("txn:hash"), "field", "value")
    diff.compare("EXEC", "EXEC")
    diff.compare(
        "EVAL",
        "EVAL",
        "redis.call('SADD',KEYS[1],ARGV[1]); redis.call('INCR',KEYS[2]); return 1",
        "2",
        k("lua:set"),
        k("lua:counter"),
        "member",
    )

    diff.compare("RESTORE source", "SET", k("restore:source"), "value")
    dump, _ = diff.kvd.call("DUMP", k("restore:source"))
    if not isinstance(dump, bytes):
        raise AssertionError(f"KVD DUMP returned {dump!r}")
    diff.compare(
        "RESTORE",
        "RESTORE",
        k("restore:target"),
        "0",
        dump,
        "REPLACE",
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", default="127.0.0.1:16379")
    parser.add_argument("--redis", default="127.0.0.1:16389")
    args = parser.parse_args()
    kvd = Client(args.kvd)
    redis = Client(args.redis)
    reports = []
    try:
        for index, flags in enumerate(FLAGS):
            _, kvd_flush = kvd.call("FLUSHDB")
            _, redis_flush = redis.call("FLUSHDB")
            if kvd_flush != redis_flush:
                raise AssertionError(f"FLUSHDB differs: KVD={kvd_flush!r} Redis={redis_flush!r}")

            kvd_set, kvd_set_raw = kvd.call(
                "CONFIG", "SET", "notify-keyspace-events", flags
            )
            redis_set, redis_set_raw = redis.call(
                "CONFIG", "SET", "notify-keyspace-events", flags
            )
            if kvd_set_raw != redis_set_raw:
                raise AssertionError(
                    f"CONFIG SET {flags!r} differs: KVD={kvd_set!r} Redis={redis_set!r}"
                )

            kvd_get, kvd_get_raw = kvd.call("CONFIG", "GET", "notify-keyspace-events")
            redis_get, redis_get_raw = redis.call("CONFIG", "GET", "notify-keyspace-events")
            if not isinstance(kvd_get, list) or len(kvd_get) != 2:
                raise AssertionError(f"unexpected KVD CONFIG GET reply: {kvd_get!r}")
            if not isinstance(redis_get, list) or len(redis_get) != 2:
                raise AssertionError(f"unexpected Redis CONFIG GET reply: {redis_get!r}")
            if kvd_get_raw != redis_get_raw:
                raise AssertionError(
                    f"CONFIG GET differs for {flags!r}: "
                    f"KVD={kvd_get_raw!r} Redis={redis_get_raw!r}"
                )

            for client in (kvd, redis):
                value, raw = client.call("CONFIG", "SET", "notify-keyspace-events", "Q")
                if not isinstance(value, RedisError):
                    raise AssertionError(f"invalid flags unexpectedly accepted: {value!r}")
                if client is kvd:
                    kvd_invalid = raw
                else:
                    redis_invalid = raw
            if kvd_invalid != redis_invalid:
                raise AssertionError(
                    f"invalid CONFIG SET differs: KVD={kvd_invalid!r} Redis={redis_invalid!r}"
                )
            _, kvd_after_invalid = kvd.call("CONFIG", "GET", "notify-keyspace-events")
            _, redis_after_invalid = redis.call("CONFIG", "GET", "notify-keyspace-events")
            if kvd_after_invalid != redis_after_invalid or kvd_after_invalid != kvd_get_raw:
                raise AssertionError(
                    f"invalid CONFIG SET changed flags: "
                    f"KVD={kvd_after_invalid!r} Redis={redis_after_invalid!r}"
                )

            kvd_restore, kvd_restore_raw = kvd.call(
                "CONFIG", "SET", "notify-keyspace-events", flags
            )
            redis_restore, redis_restore_raw = redis.call(
                "CONFIG", "SET", "notify-keyspace-events", flags
            )
            if kvd_restore_raw != redis_restore_raw:
                raise AssertionError(
                    f"CONFIG SET {flags!r} after invalid flags differs: "
                    f"KVD={kvd_restore!r} Redis={redis_restore!r}"
                )

            kvd_subscriber = Client(args.kvd)
            redis_subscriber = Client(args.redis)
            for client in (kvd_subscriber, redis_subscriber):
                _, raw = client.call("PSUBSCRIBE", PATTERN)
                if client is kvd_subscriber:
                    kvd_ack = raw
                else:
                    redis_ack = raw
            if kvd_ack != redis_ack:
                raise AssertionError(f"PSUBSCRIBE acknowledgement differs: {kvd_ack!r} {redis_ack!r}")

            diff = Differential(
                kvd, redis, kvd_subscriber, redis_subscriber, flags or "(empty)"
            )
            run_corpus(diff, f"keyspace:{index}:")
            reports.append((flags or "(empty)", 7, diff.commands, diff.event_frames))
            kvd_subscriber.close()
            redis_subscriber.close()

        for flags, config_replies, commands, event_frames in reports:
            print(
                f"keyspace differential {flags}: PASS "
                f"({config_replies} setup replies, {commands} commands, "
                f"{event_frames} byte-identical event frames)"
            )
        print(
            f"keyspace differential total: PASS "
            f"({sum(item[1] for item in reports)} setup replies, "
            f"{sum(item[2] for item in reports)} commands, "
            f"{sum(item[3] for item in reports)} event frames)"
        )
    finally:
        kvd.close()
        redis.close()


if __name__ == "__main__":
    main()
