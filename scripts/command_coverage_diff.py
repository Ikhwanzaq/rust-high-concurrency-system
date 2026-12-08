#!/usr/bin/env python3
"""Compare Redis command coverage replies with Redis 7.4."""

import argparse
import socket
import time


ACL_COMMANDS = {
    "blmpop",
    "bzmpop",
    "expiretime",
    "hrandfield",
    "linsert",
    "lmpop",
    "lpos",
    "object",
    "object|encoding",
    "object|freq",
    "object|help",
    "object|idletime",
    "object|refcount",
    "pexpiretime",
    "rename",
    "renamenx",
    "sort",
    "sort_ro",
    "touch",
    "zdiff",
    "zdiffstore",
    "zinter",
    "zintercard",
    "zinterstore",
    "zmpop",
    "zrangestore",
    "zrandmember",
    "zunion",
    "zunionstore",
}
ACL_CATEGORIES = (
    "keyspace",
    "write",
    "slow",
    "read",
    "list",
    "sortedset",
    "hash",
    "blocking",
    "dangerous",
    "fast",
)


class RedisError(str):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=10)
        self.socket.settimeout(10)
        self.stream = self.socket.makefile("rb")

    def close(self):
        self.stream.close()
        self.socket.close()

    def call(self, *args):
        parts = [value if isinstance(value, bytes) else str(value).encode() for value in args]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.socket.sendall(request)
        return self.read_reply()

    def read_reply(self):
        line = self.stream.readline()
        if not line:
            raise RuntimeError("server closed before replying")
        tag = line[:1]
        raw = bytearray(line)

        if tag in (b"+", b"-", b":", b",", b"#", b"_", b"("):
            value = line[1:-2]
            if tag == b"-":
                value = RedisError(value.decode(errors="replace"))
            elif tag == b":":
                value = int(value)
            elif tag == b",":
                value = float(value)
            elif tag == b"#":
                value = value == b"t"
            elif tag == b"_":
                value = None
            elif tag == b"(":
                value = int(value)
            return value, bytes(raw)

        if tag in (b"$", b"!", b"="):
            size = int(line[1:-2])
            if size < 0:
                return None, bytes(raw)
            body = self.stream.read(size + 2)
            if len(body) != size + 2:
                raise RuntimeError("truncated bulk reply")
            raw.extend(body)
            value = bytes(body[:-2])
            if tag == b"!":
                value = RedisError(value.decode(errors="replace"))
            elif tag == b"=":
                value = value[4:]
            return value, bytes(raw)

        if tag in (b"*", b"~", b">", b"%", b"|"):
            count = int(line[1:-2])
            if count < 0:
                return None, bytes(raw)
            items = []
            for _ in range(count * (2 if tag in (b"%", b"|") else 1)):
                value, child_raw = self.read_reply()
                items.append(value)
                raw.extend(child_raw)
            if tag == b"%":
                value = list(zip(items[::2], items[1::2]))
            elif tag == b"|":
                value, child_raw = self.read_reply()
                raw.extend(child_raw)
            else:
                value = items
            return value, bytes(raw)

        raise RuntimeError(f"unsupported RESP reply tag: {tag!r}")


class Differential:
    def __init__(self, kvd, redis, protocol):
        self.kvd = kvd
        self.redis = redis
        self.protocol = protocol
        self.exact = 0
        self.approximate = 0
        self.unordered = 0
        self.random = 0
        self.acl_categories = 0

    def compare(self, label, *args):
        actual, actual_raw = self.kvd.call(*args)
        expected, expected_raw = self.redis.call(*args)
        if actual_raw != expected_raw:
            raise AssertionError(
                f"RESP{self.protocol} {label} {args!r}: "
                f"KVD={actual_raw!r} Redis={expected_raw!r} "
                f"(values {actual!r} vs {expected!r})"
            )
        self.exact += 1
        return actual

    def compare_idle(self, label, *args):
        actual, _ = self.kvd.call(*args)
        expected, _ = self.redis.call(*args)
        if not isinstance(actual, int) or not isinstance(expected, int):
            raise AssertionError(f"{label}: invalid IDLETIME replies {actual!r}, {expected!r}")
        if abs(actual - expected) > 2:
            raise AssertionError(f"{label}: IDLETIME differs by more than 2 seconds")
        self.approximate += 1

    def compare_encoding(self, label, key, expected):
        actual = self.compare(label, "OBJECT", "ENCODING", key)
        if actual != expected.encode():
            raise AssertionError(f"{label}: expected {expected}, got {actual!r}")

    def compare_unordered(self, label, *args):
        actual, _ = self.kvd.call(*args)
        expected, _ = self.redis.call(*args)
        if not isinstance(actual, list) or not isinstance(expected, list):
            raise AssertionError(f"{label}: expected arrays, got {actual!r}, {expected!r}")
        if sorted(actual) != sorted(expected):
            raise AssertionError(f"{label}: members differ: KVD={actual!r}, Redis={expected!r}")
        self.unordered += 1

    def compare_random(
        self,
        label,
        args,
        allowed,
        count,
        with_values=False,
        value_map=None,
        single=False,
    ):
        actual, _ = self.kvd.call(*args)
        expected, _ = self.redis.call(*args)
        value_map = value_map or {}
        self._check_random_shape(label, actual, allowed, count, with_values, value_map, single)
        self._check_random_shape(label, expected, allowed, count, with_values, value_map, single)
        self.random += 1

    def compare_acl_categories(self):
        self.compare("ACL CAT categories", "ACL", "CAT")
        for category in ACL_CATEGORIES:
            actual, _ = self.kvd.call("ACL", "CAT", category)
            expected, _ = self.redis.call("ACL", "CAT", category)
            actual_names = self._acl_command_names(category, actual)
            expected_names = self._acl_command_names(category, expected)
            if actual_names != expected_names:
                raise AssertionError(
                    f"RESP{self.protocol} ACL CAT {category}: "
                    f"KVD={actual_names!r} Redis={expected_names!r}"
                )
            self.acl_categories += 1
        for category in ("all", "ALL", "@read", "missing"):
            self.compare(f"ACL CAT {category}", "ACL", "CAT", category)

    def _acl_command_names(self, category, reply):
        if not isinstance(reply, list):
            raise AssertionError(
                f"RESP{self.protocol} ACL CAT {category}: expected array, got {reply!r}"
            )
        return sorted(
            value.decode() for value in reply if value.decode() in ACL_COMMANDS
        )

    def _check_random_shape(self, label, reply, allowed, count, with_values, value_map, single):
        if single:
            values = [] if reply is None else [reply]
            if reply is not None and not isinstance(reply, bytes):
                raise AssertionError(f"{label}: expected a bulk string or null, got {reply!r}")
        elif with_values:
            if not isinstance(reply, list):
                raise AssertionError(f"{label}: expected an array, got {reply!r}")
            if self.protocol == 3:
                if any(not isinstance(pair, list) or len(pair) != 2 for pair in reply):
                    raise AssertionError(f"{label}: expected RESP3 pairs, got {reply!r}")
                values = [pair[0] for pair in reply]
                pairs = reply
            else:
                if len(reply) % 2:
                    raise AssertionError(f"{label}: expected flat RESP2 pairs, got {reply!r}")
                pairs = list(zip(reply[::2], reply[1::2]))
                values = [pair[0] for pair in pairs]
            for member, value in pairs:
                expected_value = value_map.get(member)
                value_matches = value == expected_value
                if isinstance(value, float) and expected_value is not None:
                    value_matches = value == float(expected_value)
                if member not in allowed or not value_matches:
                    raise AssertionError(f"{label}: invalid member/value pair {(member, value)!r}")
        else:
            if not isinstance(reply, list):
                raise AssertionError(f"{label}: expected an array, got {reply!r}")
            values = reply

        if any(value not in allowed for value in values):
            raise AssertionError(f"{label}: returned a non-member: {reply!r}")
        expected_count = (
            0
            if count == 0 or not allowed
            else min(count, len(allowed))
            if count > 0
            else abs(count)
        )
        if len(values) != expected_count:
            raise AssertionError(
                f"{label}: expected {expected_count} members, got {len(values)} in {reply!r}"
            )
        if count >= 0 and len(set(values)) != len(values):
            raise AssertionError(f"{label}: positive count returned duplicates: {reply!r}")


def run_corpus(diff, prefix):
    key = lambda suffix: f"{prefix}{suffix}"
    diff.compare("flushdb", "FLUSHDB")

    diff.compare("string integer setup", "SET", key("int"), "123")
    diff.compare("string short setup", "SET", key("short"), "a short value")
    diff.compare("string long setup", "SET", key("long"), "x" * 45)
    for suffix, encoding in (("int", "int"), ("short", "embstr"), ("long", "raw")):
        diff.compare_encoding(f"OBJECT ENCODING string {suffix}", key(suffix), encoding)
    diff.compare("OBJECT REFCOUNT integer", "OBJECT", "REFCOUNT", key("int"))
    diff.compare_idle("OBJECT IDLETIME", "OBJECT", "IDLETIME", key("short"))
    diff.compare("OBJECT FREQ", "OBJECT", "FREQ", key("short"))
    diff.compare("OBJECT HELP", "OBJECT", "HELP")

    diff.compare("rename missing source", "RENAME", key("missing"), key("missing-dst"))
    diff.compare("rename source setup", "SET", key("rename-src"), "payload")
    diff.compare("rename TTL setup", "PEXPIRE", key("rename-src"), 60_000)
    deadline, _ = diff.kvd.call("PEXPIRETIME", key("rename-src"))
    redis_expiry, _ = diff.redis.call("PEXPIREAT", key("rename-src"), deadline)
    if not isinstance(deadline, int) or deadline < 0 or redis_expiry != 1:
        raise AssertionError("could not align RENAME expiry fixture")
    diff.compare("RENAME", "RENAME", key("rename-src"), key("rename-dst"))
    diff.compare("RENAME source removed", "EXISTS", key("rename-src"))
    diff.compare("RENAME destination value", "GET", key("rename-dst"))
    diff.compare("RENAME preserves expiry", "PEXPIRETIME", key("rename-dst"))
    diff.compare("MULTI RENAME setup", "SET", key("multi-rename-src"), "value")
    diff.compare("MULTI RENAME start", "MULTI")
    diff.compare(
        "MULTI RENAME queued",
        "RENAME",
        key("multi-rename-src"),
        key("multi-rename-dst"),
    )
    diff.compare("MULTI RENAME exec", "EXEC")
    diff.compare("RENAMENX source setup", "SET", key("nx-src"), "value")
    diff.compare("RENAMENX", "RENAMENX", key("nx-src"), key("nx-dst"))
    diff.compare("RENAMENX existing destination", "RENAMENX", key("nx-dst"), key("rename-dst"))
    diff.compare(
        "COMMAND GETKEYS RENAME",
        "COMMAND",
        "GETKEYS",
        "RENAME",
        key("rename-src"),
        key("rename-dst"),
    )
    diff.compare(
        "COMMAND GETKEYS ZUNIONSTORE",
        "COMMAND",
        "GETKEYS",
        "ZUNIONSTORE",
        key("dst"),
        "2",
        key("za"),
        key("zb"),
    )
    diff.compare(
        "COMMAND GETKEYS SORT STORE",
        "COMMAND",
        "GETKEYS",
        "SORT",
        key("sort-list"),
        "STORE",
        key("sort-dst"),
    )
    diff.compare("TOUCH", "TOUCH", key("rename-dst"), key("missing"))
    diff.compare("EXPIRETIME", "EXPIRETIME", key("rename-dst"))
    diff.compare("PEXPIRETIME", "PEXPIRETIME", key("rename-dst"))
    diff.compare("EXPIRETIME persistent", "EXPIRETIME", key("nx-dst"))
    diff.compare("OBJECT FREQ wrong arity", "OBJECT", "FREQ")
    diff.compare("OBJECT wrong arity", "OBJECT")
    diff.compare("OBJECT ENCODING wrong arity", "OBJECT", "ENCODING")
    diff.compare("OBJECT HELP wrong arity", "OBJECT", "HELP", "extra")
    diff.compare("OBJECT unknown subcommand", "OBJECT", "UNKNOWN")

    diff.compare("list setup", "RPUSH", key("list"), "3", "1", "2")
    diff.compare("LINSERT BEFORE", "LINSERT", key("list"), "BEFORE", "2", "1.5")
    diff.compare("LINSERT missing key", "LINSERT", key("missing-list"), "AFTER", "pivot", "x")
    diff.compare("LINSERT missing pivot", "LINSERT", key("list"), "AFTER", "absent", "x")
    diff.compare("LPOS", "LPOS", key("list"), "1.5")
    diff.compare("LPOS COUNT", "LPOS", key("list"), "1", "COUNT", "2")
    diff.compare("LPOS count-zero setup", "RPUSH", key("list-pos"), "1", "2", "1", "2", "1")
    diff.compare("LPOS COUNT 0", "LPOS", key("list-pos"), "1", "COUNT", "0")
    diff.compare("LPOS negative rank", "LPOS", key("list-pos"), "1", "RANK", "-2")
    diff.compare(
        "LPOS negative rank COUNT 0 MAXLEN",
        "LPOS",
        key("list-pos"),
        "1",
        "RANK",
        "-1",
        "COUNT",
        "0",
        "MAXLEN",
        "3",
    )
    diff.compare("LPOS COUNT 0 missing", "LPOS", key("missing-list"), "1", "COUNT", "0")
    diff.compare("LPOS zero rank", "LPOS", key("list-pos"), "1", "RANK", "0")
    diff.compare("LPOS negative count", "LPOS", key("list-pos"), "1", "COUNT", "-1")
    diff.compare("list wrong type setup", "SET", key("wrong-list"), "value")
    diff.compare("LINSERT wrong type", "LINSERT", key("wrong-list"), "BEFORE", "value", "x")
    diff.compare("LPOS wrong type", "LPOS", key("wrong-list"), "value")
    diff.compare("LMPOP wrong type", "LMPOP", "1", key("wrong-list"), "LEFT")
    diff.compare("BLMPOP wrong type", "BLMPOP", "0", "1", key("wrong-list"), "LEFT")
    diff.compare("LMPOP", "LMPOP", "1", key("list"), "LEFT", "COUNT", "2")
    diff.compare("LMPOP numkeys zero", "LMPOP", "0", key("list"), "LEFT")
    diff.compare("LMPOP numkeys invalid", "LMPOP", "not-an-int", key("list"), "LEFT")
    diff.compare("BLMPOP numkeys invalid", "BLMPOP", "0", "not-an-int", key("list"), "LEFT")
    diff.compare("LMPOP arity", "LMPOP")
    diff.compare("BLMPOP timeout", "BLMPOP", "0.01", "1", key("empty-blmpop"), "LEFT")
    diff.compare("BLMPOP setup", "RPUSH", key("blocking-list"), "a", "b")
    diff.compare(
        "BLMPOP",
        "BLMPOP",
        "0",
        "1",
        key("blocking-list"),
        "RIGHT",
        "COUNT",
        "2",
    )
    diff.compare("MULTI BLMPOP setup", "RPUSH", key("multi-blmpop"), "value")
    diff.compare("MULTI BLMPOP start", "MULTI")
    diff.compare(
        "MULTI BLMPOP queued",
        "BLMPOP",
        "0",
        "1",
        key("multi-blmpop"),
        "LEFT",
    )
    diff.compare("MULTI BLMPOP exec", "EXEC")

    diff.compare("hash setup", "HSET", key("hash"), "a", "value-a", "b", "value-b")
    diff.compare_random(
        "HRANDFIELD single",
        ("HRANDFIELD", key("hash")),
        {b"a", b"b"},
        1,
        single=True,
    )
    diff.compare_random(
        "HRANDFIELD",
        ("HRANDFIELD", key("hash"), "1"),
        {b"a", b"b"},
        1,
    )
    diff.compare_random(
        "HRANDFIELD negative count WITHVALUES",
        ("HRANDFIELD", key("hash"), "-4", "WITHVALUES"),
        {b"a", b"b"},
        -4,
        with_values=True,
        value_map={b"a": b"value-a", b"b": b"value-b"},
    )
    diff.compare_random(
        "HRANDFIELD zero count",
        ("HRANDFIELD", key("hash"), "0"),
        {b"a", b"b"},
        0,
    )
    diff.compare_random(
        "HRANDFIELD missing key",
        ("HRANDFIELD", key("missing-hash"), "2"),
        set(),
        2,
    )
    diff.compare("HRANDFIELD invalid count", "HRANDFIELD", key("hash"), "not-an-int")
    diff.compare("HRANDFIELD count overflow", "HRANDFIELD", key("hash"), "9223372036854775808")
    diff.compare("HRANDFIELD negative count overflow", "HRANDFIELD", key("hash"), "-9223372036854775808")
    diff.compare("ZRANDMEMBER negative count overflow", "ZRANDMEMBER", key("missing-zset"), "-9223372036854775808")
    diff.compare("hash wrong type setup", "SET", key("wrong-hash"), "value")
    diff.compare("HRANDFIELD wrong type", "HRANDFIELD", key("wrong-hash"))

    diff.compare("zset a setup", "ZADD", key("za"), "1", "a", "2", "b")
    diff.compare("zset b setup", "ZADD", key("zb"), "2", "a", "3", "c")
    diff.compare("ZUNION WITHSCORES", "ZUNION", "2", key("za"), key("zb"), "WITHSCORES")
    diff.compare(
        "ZUNION weights aggregate",
        "ZUNION",
        "2",
        key("za"),
        key("zb"),
        "WEIGHTS",
        "2",
        "3",
        "AGGREGATE",
        "MAX",
        "WITHSCORES",
    )
    diff.compare("ZINTER", "ZINTER", "2", key("za"), key("zb"))
    diff.compare(
        "ZINTER weights aggregate",
        "ZINTER",
        "2",
        key("za"),
        key("zb"),
        "WEIGHTS",
        "2",
        "3",
        "AGGREGATE",
        "MIN",
        "WITHSCORES",
    )
    diff.compare("ZDIFF", "ZDIFF", "2", key("za"), key("zb"))
    diff.compare("ZDIFF WITHSCORES", "ZDIFF", "2", key("za"), key("zb"), "WITHSCORES")
    diff.compare("ZINTERCARD", "ZINTERCARD", "2", key("za"), key("zb"))
    diff.compare("ZINTERCARD LIMIT", "ZINTERCARD", "2", key("za"), key("zb"), "LIMIT", "1")
    diff.compare_random(
        "ZRANDMEMBER single",
        ("ZRANDMEMBER", key("za")),
        {b"a", b"b"},
        1,
        single=True,
    )
    diff.compare_random(
        "ZRANDMEMBER",
        ("ZRANDMEMBER", key("za"), "3"),
        {b"a", b"b"},
        3,
    )
    diff.compare_random(
        "ZRANDMEMBER positive WITHSCORES",
        ("ZRANDMEMBER", key("za"), "2", "WITHSCORES"),
        {b"a", b"b"},
        2,
        with_values=True,
        value_map={b"a": b"1", b"b": b"2"},
    )
    diff.compare_random(
        "ZRANDMEMBER negative WITHSCORES",
        ("ZRANDMEMBER", key("za"), "-4", "WITHSCORES"),
        {b"a", b"b"},
        -4,
        with_values=True,
        value_map={b"a": b"1", b"b": b"2"},
    )
    diff.compare_random(
        "ZRANDMEMBER zero count",
        ("ZRANDMEMBER", key("za"), "0"),
        {b"a", b"b"},
        0,
    )
    diff.compare_random(
        "ZRANDMEMBER missing key",
        ("ZRANDMEMBER", key("missing-zset"), "2"),
        set(),
        2,
    )
    diff.compare("ZRANDMEMBER invalid count", "ZRANDMEMBER", key("za"), "not-an-int")
    diff.compare("ZRANDMEMBER count overflow", "ZRANDMEMBER", key("za"), "9223372036854775808")
    diff.compare(
        "ZRANDMEMBER negative count overflow",
        "ZRANDMEMBER",
        key("za"),
        "-9223372036854775808",
    )
    diff.compare("ZUNIONSTORE", "ZUNIONSTORE", key("zunion"), "2", key("za"), key("zb"))
    diff.compare(
        "ZUNIONSTORE WEIGHTS",
        "ZUNIONSTORE",
        key("zunion-weights"),
        "2",
        key("za"),
        key("zb"),
        "WEIGHTS",
        "2",
        "3",
    )
    diff.compare("ZINTERSTORE", "ZINTERSTORE", key("zinter"), "2", key("za"), key("zb"))
    diff.compare("ZDIFFSTORE", "ZDIFFSTORE", key("zdiff"), "2", key("za"), key("zb"))
    diff.compare(
        "ZRANGESTORE",
        "ZRANGESTORE",
        key("zrange"),
        key("zunion"),
        "0",
        "-1",
    )
    diff.compare("ZMPOP", "ZMPOP", "2", key("zunion"), key("zinter"), "MIN", "COUNT", "2")
    diff.compare("ZMPOP numkeys invalid", "ZMPOP", "not-an-int", key("zunion"), "MIN")
    diff.compare("BZMPOP timeout", "BZMPOP", "0.01", "1", key("empty-bzmpop"), "MIN")
    diff.compare("BZMPOP numkeys invalid", "BZMPOP", "0", "not-an-int", key("bzmpop"), "MIN")
    diff.compare("BZMPOP setup", "ZADD", key("bzmpop"), "1", "member")
    diff.compare("BZMPOP", "BZMPOP", "0", "1", key("bzmpop"), "MAX", "COUNT", "1")
    diff.compare("MULTI BZMPOP setup", "ZADD", key("multi-bzmpop"), "1", "member")
    diff.compare("MULTI BZMPOP start", "MULTI")
    diff.compare(
        "MULTI BZMPOP queued",
        "BZMPOP",
        "0",
        "1",
        key("multi-bzmpop"),
        "MIN",
    )
    diff.compare("MULTI BZMPOP exec", "EXEC")
    diff.compare("ZUNION bad weight", "ZUNION", "1", key("za"), "WEIGHTS", "not-a-number")
    diff.compare(
        "ZUNIONSTORE bad weight",
        "ZUNIONSTORE",
        key("bad-weight"),
        "1",
        key("za"),
        "WEIGHTS",
        "not-a-number",
    )
    diff.compare(
        "ZINTERSTORE weights count",
        "ZINTERSTORE",
        key("bad-weight-count"),
        "2",
        key("za"),
        key("zb"),
        "WEIGHTS",
        "1",
    )
    diff.compare(
        "ZUNION bad numkeys",
        "ZUNION",
        "not-an-int",
        key("za"),
    )
    diff.compare("ZUNION zero numkeys", "ZUNION", "0")
    diff.compare(
        "ZUNION weights count",
        "ZUNION",
        "2",
        key("za"),
        key("zb"),
        "WEIGHTS",
        "1",
    )
    diff.compare("ZUNION wrong type setup", "SET", key("wrong-zset"), "value")
    diff.compare("ZUNION wrong type", "ZUNION", "1", key("wrong-zset"))
    diff.compare("ZUNIONSTORE wrong type", "ZUNIONSTORE", key("wrong-store"), "1", key("wrong-zset"))
    diff.compare("ZINTERCARD wrong type", "ZINTERCARD", "1", key("wrong-zset"))
    diff.compare("ZRANGESTORE wrong type", "ZRANGESTORE", key("wrong-range"), key("wrong-zset"), "0", "-1")
    diff.compare("ZMPOP wrong type", "ZMPOP", "1", key("wrong-zset"), "MIN")
    diff.compare("BZMPOP wrong type", "BZMPOP", "0", "1", key("wrong-zset"), "MAX")

    diff.compare("sort strings setup", "RPUSH", key("sort-list"), "3", "1", "2")
    diff.compare("SORT numeric", "SORT", key("sort-list"))
    diff.compare("SORT ASC", "SORT", key("sort-list"), "ASC", "LIMIT", "0", "2")
    diff.compare("SORT DESC LIMIT", "SORT", key("sort-list"), "DESC", "LIMIT", "1", "2")
    diff.compare("SORT ALPHA", "SORT", key("sort-list"), "ALPHA")
    diff.compare("SORT ALPHA DESC", "SORT", key("sort-list"), "ALPHA", "DESC")
    diff.compare("SORT BY nosort", "SORT", key("sort-list"), "BY", "nosort")
    diff.compare("SORT set setup", "SADD", key("sort-set"), "a", "b", "c")
    diff.compare_unordered(
        "SORT BY nosort set",
        "SORT",
        key("sort-set"),
        "BY",
        "nosort",
    )
    diff.compare("SORT_RO GET #", "SORT_RO", key("sort-list"), "GET", "#")
    diff.compare("SORT BY numeric pattern", "SET", key("weight:1"), "2")
    diff.compare("SORT BY numeric pattern", "SET", key("weight:2"), "1")
    diff.compare("SORT BY and GET #", "SORT", key("sort-list"), "BY", key("weight:*"), "GET", "#")
    diff.compare(
        "SORT_RO BY/GET/LIMIT/DESC",
        "SORT_RO",
        key("sort-list"),
        "BY",
        key("weight:*"),
        "GET",
        "#",
        "LIMIT",
        "0",
        "2",
        "DESC",
    )
    diff.compare("SORT hash setup", "HSET", key("hash:1"), "name", "first")
    diff.compare("SORT hash setup", "HSET", key("hash:2"), "name", "second")
    diff.compare(
        "SORT GET hash field",
        "SORT",
        key("sort-list"),
        "BY",
        "nosort",
        "GET",
        key("hash:*->name"),
    )
    diff.compare("SORT STORE not allowed on SORT_RO", "SORT_RO", key("sort-list"), "STORE", key("sort-ro"))
    diff.compare(
        "SORT STORE",
        "SORT",
        key("sort-list"),
        "BY",
        key("weight:*"),
        "STORE",
        key("sort-dst"),
    )
    diff.compare("SORT STORE result", "LRANGE", key("sort-dst"), "0", "-1")
    diff.compare("SORT wrong type setup", "SET", key("wrong-sort"), "value")
    diff.compare("SORT wrong type", "SORT", key("wrong-sort"))
    diff.compare("SORT invalid option", "SORT", key("sort-list"), "UNKNOWN")
    diff.compare("SORT wrong arity", "SORT")
    diff.compare("SORT_RO wrong arity", "SORT_RO")

    diff.compare("string 44-byte setup", "SET", key("embstr-limit"), "x" * 44)
    diff.compare("OBJECT ENCODING embstr limit", "OBJECT", "ENCODING", key("embstr-limit"))
    diff.compare("HASH hashtable setup", "HSET", key("hash-large"), *[
        item for index in range(513) for item in (f"field-{index}", "value")
    ])
    diff.compare("OBJECT ENCODING hash hashtable", "OBJECT", "ENCODING", key("hash-large"))
    diff.compare("HASH long value setup", "HSET", key("hash-long"), "field", "x" * 65)
    diff.compare("OBJECT ENCODING hash long value", "OBJECT", "ENCODING", key("hash-long"))
    diff.compare(
        "SET intset threshold setup",
        "SADD",
        key("intset-large"),
        *[str(index) for index in range(513)],
    )
    diff.compare("OBJECT ENCODING intset threshold", "OBJECT", "ENCODING", key("intset-large"))
    diff.compare(
        "SET listpack threshold setup",
        "SADD",
        key("set-large"),
        *[f"member-{index}" for index in range(129)],
    )
    diff.compare("OBJECT ENCODING set hashtable", "OBJECT", "ENCODING", key("set-large"))
    diff.compare(
        "ZSET skiplist threshold setup",
        "ZADD",
        key("zset-large"),
        *[item for index in range(129) for item in (str(index), f"member-{index}")],
    )
    diff.compare("OBJECT ENCODING zset skiplist", "OBJECT", "ENCODING", key("zset-large"))
    diff.compare(
        "ZSET long member setup",
        "ZADD",
        key("zset-long"),
        "1",
        "x" * 65,
    )
    diff.compare("OBJECT ENCODING zset long member", "OBJECT", "ENCODING", key("zset-long"))

    diff.compare(
        "Lua blocking multipop",
        "EVAL",
        "return redis.call('BLMPOP', 0.01, 1, KEYS[1], 'LEFT')",
        "1",
        key("empty-lua-list"),
    )
    diff.compare("Lua BLMPOP ready setup", "RPUSH", key("ready-lua-list"), "value")
    diff.compare(
        "Lua BLMPOP ready",
        "EVAL",
        "return redis.call('BLMPOP', 0, 1, KEYS[1], 'LEFT')",
        "1",
        key("ready-lua-list"),
    )
    diff.compare(
        "Lua blocking zset multipop",
        "EVAL",
        "return redis.call('BZMPOP', 0.01, 1, KEYS[1], 'MIN')",
        "1",
        key("empty-lua-zset"),
    )
    diff.compare("Lua BZMPOP ready setup", "ZADD", key("ready-lua-zset"), "1", "value")
    diff.compare(
        "Lua BZMPOP ready",
        "EVAL",
        "return redis.call('BZMPOP', 0, 1, KEYS[1], 'MIN')",
        "1",
        key("ready-lua-zset"),
    )

    diff.compare("LIST encoding setup", "RPUSH", key("encoding-list"), "1")
    diff.compare_encoding("OBJECT ENCODING list", key("encoding-list"), "listpack")
    diff.compare(
        "LIST encoding 8185-byte setup",
        "RPUSH",
        key("encoding-list-8185"),
        "x" * 8185,
    )
    diff.compare_encoding("OBJECT ENCODING list 8185 bytes", key("encoding-list-8185"), "listpack")
    diff.compare(
        "LIST encoding aggregate-size setup",
        "RPUSH",
        key("encoding-list-aggregate"),
        *["xx"] * 4093,
    )
    diff.compare_encoding(
        "OBJECT ENCODING list aggregate size",
        key("encoding-list-aggregate"),
        "quicklist",
    )
    diff.compare("STRING 44-byte setup", "SET", key("string-44"), "x" * 44)
    diff.compare_encoding("OBJECT ENCODING string 44", key("string-44"), "embstr")
    diff.compare("HASH encoding setup", "HSET", key("encoding-hash"), "field", "value")
    diff.compare_encoding("OBJECT ENCODING hash", key("encoding-hash"), "listpack")
    diff.compare(
        "HASH 512-entry setup",
        "HSET",
        key("hash-512"),
        *[item for index in range(512) for item in (f"field-{index}", "value")],
    )
    diff.compare_encoding("OBJECT ENCODING hash 512", key("hash-512"), "listpack")
    diff.compare(
        "HASH 513-entry setup",
        "HSET",
        key("hash-513"),
        *[item for index in range(513) for item in (f"field-{index}", "value")],
    )
    diff.compare_encoding("OBJECT ENCODING hash 513", key("hash-513"), "hashtable")
    diff.compare("HASH 64-byte value setup", "HSET", key("hash-64"), "field", "x" * 64)
    diff.compare_encoding("OBJECT ENCODING hash value 64", key("hash-64"), "listpack")
    diff.compare("HASH 65-byte value setup", "HSET", key("hash-65"), "field", "x" * 65)
    diff.compare_encoding("OBJECT ENCODING hash value 65", key("hash-65"), "hashtable")
    diff.compare(
        "SET 512 integer setup",
        "SADD",
        key("intset-512"),
        *[str(index) for index in range(512)],
    )
    diff.compare_encoding("OBJECT ENCODING intset 512", key("intset-512"), "intset")
    diff.compare(
        "SET 513 integer setup",
        "SADD",
        key("intset-513"),
        *[str(index) for index in range(513)],
    )
    diff.compare_encoding("OBJECT ENCODING intset 513", key("intset-513"), "hashtable")
    diff.compare(
        "SET 128 listpack setup",
        "SADD",
        key("set-128"),
        *[f"member-{index}" for index in range(128)],
    )
    diff.compare_encoding("OBJECT ENCODING set 128", key("set-128"), "listpack")
    diff.compare(
        "SET 129 listpack setup",
        "SADD",
        key("set-129"),
        *[f"member-{index}" for index in range(129)],
    )
    diff.compare_encoding("OBJECT ENCODING set 129", key("set-129"), "hashtable")
    diff.compare("SET 64-byte member setup", "SADD", key("set-64"), "x" * 64)
    diff.compare_encoding("OBJECT ENCODING set value 64", key("set-64"), "listpack")
    diff.compare("SET 65-byte member setup", "SADD", key("set-65"), "x" * 65)
    diff.compare_encoding("OBJECT ENCODING set value 65", key("set-65"), "hashtable")
    diff.compare(
        "ZSET 128 listpack setup",
        "ZADD",
        key("zset-128"),
        *[item for index in range(128) for item in (str(index), f"member-{index}")],
    )
    diff.compare_encoding("OBJECT ENCODING zset 128", key("zset-128"), "listpack")
    diff.compare(
        "ZSET 129 skiplist setup",
        "ZADD",
        key("zset-129"),
        *[item for index in range(129) for item in (str(index), f"member-{index}")],
    )
    diff.compare_encoding("OBJECT ENCODING zset 129", key("zset-129"), "skiplist")
    diff.compare("ZSET 64-byte member setup", "ZADD", key("zset-64"), "1", "x" * 64)
    diff.compare_encoding("OBJECT ENCODING zset member 64", key("zset-64"), "listpack")
    diff.compare("ZSET 65-byte member setup", "ZADD", key("zset-65"), "1", "x" * 65)
    diff.compare_encoding("OBJECT ENCODING zset member 65", key("zset-65"), "skiplist")
    diff.compare("STREAM encoding setup", "XADD", key("encoding-stream"), "1-0", "f", "v")
    diff.compare_encoding("OBJECT ENCODING stream", key("encoding-stream"), "stream")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", default="127.0.0.1:16379")
    parser.add_argument("--redis", default="127.0.0.1:16390")
    args = parser.parse_args()
    total = {
        "exact": 0,
        "approximate": 0,
        "unordered": 0,
        "random": 0,
        "acl_categories": 0,
    }
    kvd = Client(args.kvd)
    redis = Client(args.redis)
    try:
        for protocol in (2, 3):
            if protocol == 3:
                kvd.call("HELLO", "3")
                redis.call("HELLO", "3")
            diff = Differential(kvd, redis, protocol)
            run_corpus(diff, f"coverage:{protocol}:")
            diff.compare_acl_categories()
            total["exact"] += diff.exact
            total["approximate"] += diff.approximate
            total["unordered"] += diff.unordered
            total["random"] += diff.random
            total["acl_categories"] += diff.acl_categories
            print(
                f"command coverage RESP{protocol}: PASS "
                f"({diff.exact} exact, {diff.approximate} approximate, "
                f"{diff.unordered} unordered, {diff.random} random comparisons, "
                f"{diff.acl_categories} ACL categories)"
            )
        print(
            "command coverage total: PASS "
            f"({total['exact']} exact, {total['approximate']} approximate, "
            f"{total['unordered']} unordered, {total['random']} random comparisons, "
            f"{total['acl_categories']} ACL categories)"
        )
    finally:
        kvd.close()
        redis.close()


if __name__ == "__main__":
    main()
