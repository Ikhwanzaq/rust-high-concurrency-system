#!/usr/bin/env python3
"""Compare KVD RESP3 reply shapes and tracking pushes with Redis 7.4."""

import argparse
from collections import Counter
from pathlib import Path
import re
import select
import socket
import time


class Push(list):
    pass


class RespError(str):
    pass


class ReplyFrame:
    def __init__(self, kind, value, raw, children=()):
        self.kind = kind
        self.value = value
        self.raw = raw
        self.children = children

    def canonical(self, normalized_fields=None):
        normalized_fields = normalized_fields or {}
        if self.kind == "map":
            pairs = []
            for key, value in self.children:
                replacement = normalized_fields.get(key.value)
                value_raw = (
                    replacement
                    if replacement is not None
                    else value.canonical(normalized_fields)
                )
                pairs.append((key.canonical(normalized_fields), value_raw))
            pairs.sort()
            return b"%" + str(len(pairs)).encode() + b"\r\n" + b"".join(
                key + value for key, value in pairs
            )
        if self.kind == "set":
            values = sorted(child.canonical(normalized_fields) for child in self.children)
            return b"~" + str(len(values)).encode() + b"\r\n" + b"".join(values)
        if self.kind in ("array", "push"):
            prefix = b">" if self.kind == "push" else b"*"
            values = [child.canonical(normalized_fields) for child in self.children]
            return prefix + str(len(values)).encode() + b"\r\n" + b"".join(values)
        return self.raw

    def type_counts(self):
        counts = Counter()
        if self.kind in ("map", "set", "null", "double", "boolean", "push"):
            counts[self.kind] += 1
        if self.kind == "map":
            for key, value in self.children:
                counts.update(key.type_counts())
                counts.update(value.type_counts())
        else:
            for child in self.children:
                counts.update(child.type_counts())
        return counts


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=5)
        self.socket.settimeout(5)
        self.buffer = bytearray()
        self.commands = 0
        self.last_frame = None
        self.type_counts = Counter()

    def _take(self, size):
        while len(self.buffer) < size:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        result = bytes(self.buffer[:size])
        del self.buffer[:size]
        return result

    def _line(self):
        while b"\r\n" not in self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        line, _, rest = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(rest)
        return bytes(line)

    def _read_frame(self):
        prefix = self._take(1)
        if prefix in (b"+", b"-", b":", b",", b"#"):
            value = self._line()
            raw = prefix + value + b"\r\n"
            if prefix == b"-":
                return ReplyFrame("error", RespError(value.decode()), raw)
            if prefix == b":":
                return ReplyFrame("integer", int(value), raw)
            if prefix == b",":
                return ReplyFrame("double", float(value), raw)
            if prefix == b"#":
                return ReplyFrame("boolean", value == b"t", raw)
            return ReplyFrame("simple", value.decode(), raw)
        if prefix == b"_":
            line = self._line()
            return ReplyFrame("null", None, prefix + line + b"\r\n")
        if prefix in (b"$", b"=", b"!"):
            length = int(self._line())
            header = prefix + str(length).encode() + b"\r\n"
            if length == -1:
                return ReplyFrame("null", None, header)
            body = self._take(length + 2)
            value = body[:-2]
            if prefix == b"!":
                return ReplyFrame("error", RespError(value.decode()), header + body)
            return ReplyFrame("bulk", value, header + body)
        if prefix in (b"*", b"~", b">"):
            length = int(self._line())
            header = prefix + str(length).encode() + b"\r\n"
            if length == -1:
                return ReplyFrame("null", None, header)
            children = [self._read_frame() for _ in range(length)]
            raw = header + b"".join(child.raw for child in children)
            if prefix == b">":
                return ReplyFrame("push", Push([child.value for child in children]), raw, children)
            if prefix == b"~":
                return ReplyFrame(
                    "set", frozenset(child.value for child in children), raw, children
                )
            return ReplyFrame("array", [child.value for child in children], raw, children)
        if prefix == b"%":
            length = int(self._line())
            header = prefix + str(length).encode() + b"\r\n"
            children = [
                (self._read_frame(), self._read_frame()) for _ in range(length)
            ]
            raw = header + b"".join(
                key.raw + value.raw for key, value in children
            )
            value = {key.value: item.value for key, item in children}
            return ReplyFrame("map", value, raw, children)
        raise RuntimeError(f"unexpected RESP3 prefix {prefix!r}")

    def read(self):
        self.last_frame = self._read_frame()
        self.type_counts.update(self.last_frame.type_counts())
        return self.last_frame.value

    def call(self, *args):
        parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.socket.sendall(request)
        self.commands += 1
        return self.read()

    def has_reply(self, wait=0.1):
        time.sleep(wait)
        readable, _, _ = select.select([self.socket], [], [], 0)
        return bool(readable)


def equal(label, left, right):
    if left != right:
        raise RuntimeError(f"{label} differs: KVD={left!r} Redis={right!r}")


def bulk_frame(value):
    return f"${len(value)}\r\n".encode() + value + b"\r\n"


HELLO_NORMALIZED_FIELDS = {
    b"server": bulk_frame(b"server"),
    b"version": bulk_frame(b"version"),
    b"id": b":0\r\n",
    b"mode": bulk_frame(b"mode"),
    b"role": bulk_frame(b"role"),
    b"modules": b"*0\r\n",
}
XINFO_STREAM_NORMALIZED_FIELDS = {
    b"radix-tree-keys": b":0\r\n",
    b"radix-tree-nodes": b":0\r\n",
}
XINFO_CONSUMER_NORMALIZED_FIELDS = {
    b"idle": b":0\r\n",
    b"inactive": b":0\r\n",
}


def normalized_fields(args):
    if args and str(args[0]).upper() == "HELLO":
        return HELLO_NORMALIZED_FIELDS
    if len(args) >= 2 and str(args[0]).upper() == "XINFO":
        if str(args[1]).upper() == "STREAM":
            return XINFO_STREAM_NORMALIZED_FIELDS
        if str(args[1]).upper() == "CONSUMERS":
            return XINFO_CONSUMER_NORMALIZED_FIELDS
    return {}


def normalized_reply(args, reply):
    command = str(args[0]).upper() if args else ""
    if command in ("SMEMBERS", "SINTER", "SUNION", "SDIFF") and isinstance(reply, list):
        return sorted(reply)
    if (
        command == "SSCAN"
        and isinstance(reply, list)
        and len(reply) == 2
        and isinstance(reply[1], list)
    ):
        return [reply[0], sorted(reply[1])]
    if len(args) >= 2 and str(args[0]).upper() == "XINFO":
        subcommand = str(args[1]).upper()
        if subcommand == "STREAM" and isinstance(reply, dict):
            reply = dict(reply)
            reply[b"radix-tree-keys"] = 0
            reply[b"radix-tree-nodes"] = 0
        elif subcommand == "CONSUMERS" and isinstance(reply, list):
            reply = [
                {**row, b"idle": 0, b"inactive": 0}
                for row in reply
            ]
    return reply


def compare_frames(label, left, right, normalizers=None):
    left_raw = left.last_frame.canonical(normalizers)
    right_raw = right.last_frame.canonical(normalizers)
    if left_raw != right_raw:
        raise RuntimeError(
            f"{label} raw reply differs: KVD={left_raw!r} Redis={right_raw!r}"
        )


def command_table():
    source = (Path(__file__).resolve().parents[1] / "src" / "acl.rs").read_text()
    match = re.search(
        r"pub const COMMANDS:\s*&\[&str\]\s*=\s*&\[(.*?)\];", source, re.DOTALL
    )
    if match is None:
        raise RuntimeError("could not read the command table from src/acl.rs")
    return re.findall(r'"([a-z0-9_]+)"', match.group(1))


def push(client, label):
    reply = client.read()
    if not isinstance(reply, Push) or len(reply) != 2 or reply[0] != b"invalidate":
        raise RuntimeError(f"{label}: expected invalidate push, got {reply!r}")
    return reply[1]


def setup_pair(kvd, redis):
    left, right = kvd.call("HELLO", "3"), redis.call("HELLO", "3")
    if not isinstance(left, dict) or not isinstance(right, dict):
        raise RuntimeError("HELLO 3 did not return maps")
    compare_frames("HELLO 3", kvd, redis, HELLO_NORMALIZED_FIELDS)
    for field in (b"server", b"version", b"proto", b"id", b"mode", b"role", b"modules"):
        if field not in left or field not in right:
            raise RuntimeError(f"HELLO 3 map lacks {field!r}")
    if left[b"proto"] != 3 or right[b"proto"] != 3:
        raise RuntimeError("HELLO 3 did not select protocol 3")


RESP3_SHAPE_CASES = {
    "append",
    "acl",
    "bitcount",
    "bitfield",
    "bitfield_ro",
    "bitop",
    "bitpos",
    "blmove",
    "blpop",
    "brpop",
    "bzpopmax",
    "bzpopmin",
    "client",
    "config",
    "eval",
    "eval_ro",
    "evalsha",
    "evalsha_ro",
    "get",
    "getbit",
    "getdel",
    "getex",
    "getrange",
    "getset",
    "hget",
    "hgetall",
    "hincrbyfloat",
    "incrbyfloat",
    "hmget",
    "hello",
    "lcs",
    "lindex",
    "lmove",
    "lpop",
    "mget",
    "msetnx",
    "pfadd",
    "pfcount",
    "pfdebug",
    "pfmerge",
    "psetex",
    "rpop",
    "scard",
    "sadd",
    "sdiff",
    "sdiffstore",
    "sinter",
    "sintercard",
    "sinterstore",
    "sismember",
    "smembers",
    "smismember",
    "smove",
    "spop",
    "srandmember",
    "srem",
    "sscan",
    "sunion",
    "sunionstore",
    "set",
    "setbit",
    "setex",
    "setnx",
    "setrange",
    "strlen",
    "substr",
    "zadd",
    "zincrby",
    "zmscore",
    "zpopmax",
    "zpopmin",
    "zrange",
    "zrangebyscore",
    "zrank",
    "zrevrange",
    "zrevrangebyscore",
    "zrevrank",
    "zscore",
    "xinfo",
    "xread",
    "xreadgroup",
}


def run_shape_case(command, compare):
    if command == "acl":
        compare("ACL", "SETUSER", "resp3-user", "on", "nopass", "allkeys", "allchannels", "+@all")
        reply, _ = compare("ACL", "GETUSER", "resp3-user")
        if not isinstance(reply, dict):
            raise RuntimeError("ACL GETUSER did not return a RESP3 map")
        compare("ACL", "GETUSER", "resp3-missing-user")
    elif command in {
        "scard",
        "sadd",
        "sdiff",
        "sdiffstore",
        "sinter",
        "sintercard",
        "sinterstore",
        "sismember",
        "smembers",
        "smismember",
        "smove",
        "spop",
        "srandmember",
        "srem",
        "sscan",
        "sunion",
        "sunionstore",
    }:
        first = f"resp3:{command}:first"
        second = f"resp3:{command}:second"
        destination = f"resp3:{command}:destination"
        compare("SADD", first, "one", "two")
        compare("SADD", second, "two", "three")
        if command == "scard":
            compare("SCARD", first)
        elif command == "sadd":
            compare("SADD", first, "three")
        elif command == "sdiff":
            compare("SDIFF", first, second)
        elif command == "sdiffstore":
            compare("SDIFFSTORE", destination, first, second)
        elif command == "sinter":
            compare("SINTER", first, second)
        elif command == "sintercard":
            compare("SINTERCARD", "2", first, second, "LIMIT", "1")
        elif command == "sinterstore":
            compare("SINTERSTORE", destination, first, second)
        elif command == "sismember":
            compare("SISMEMBER", first, "one")
        elif command == "smembers":
            compare("SMEMBERS", first)
        elif command == "smismember":
            compare("SMISMEMBER", first, "one", "missing")
        elif command == "smove":
            compare("SMOVE", first, destination, "one")
        elif command == "spop":
            key = f"resp3:{command}:singleton"
            compare("SADD", key, "only")
            compare("SPOP", key, "1")
        elif command == "srandmember":
            key = f"resp3:{command}:singleton"
            compare("SADD", key, "only")
            compare("SRANDMEMBER", key, "1")
            compare("SRANDMEMBER", key, "-3")
        elif command == "srem":
            compare("SREM", first, "two")
        elif command == "sscan":
            compare("SSCAN", first, "0", "COUNT", "10")
        elif command == "sunion":
            compare("SUNION", first, second)
        else:
            compare("SUNIONSTORE", destination, first, second)
    elif command == "client":
        compare("CLIENT", "GETNAME")
        compare("CLIENT", "TRACKING", "ON")
        reply, _ = compare("CLIENT", "TRACKINGINFO")
        if not isinstance(reply, dict):
            raise RuntimeError("CLIENT TRACKINGINFO did not return a RESP3 map")
        compare("CLIENT", "TRACKING", "OFF")
    elif command == "get":
        compare("GET", "resp3:missing-string")
    elif command in {
        "append",
        "strlen",
        "getrange",
        "substr",
        "setrange",
        "getset",
        "getdel",
        "getex",
        "setnx",
        "setex",
        "psetex",
        "msetnx",
        "incrbyfloat",
        "lcs",
    }:
        key = f"resp3:{command}:string"
        compare("SET", key, "abc")
        if command == "append":
            compare("APPEND", key, "d")
        elif command == "strlen":
            compare("STRLEN", key)
        elif command == "getrange":
            compare("GETRANGE", key, "1", "-1")
        elif command == "substr":
            compare("SUBSTR", key, "0", "1")
        elif command == "setrange":
            compare("SETRANGE", key, "4", "x")
        elif command == "getset":
            compare("GETSET", key, "new")
        elif command == "getdel":
            compare("GETDEL", key)
        elif command == "getex":
            compare("GETEX", key, "PERSIST")
        elif command == "setnx":
            compare("SETNX", key, "new")
        elif command == "setex":
            compare("SETEX", key, "60", "new")
        elif command == "psetex":
            compare("PSETEX", key, "60000", "new")
        elif command == "msetnx":
            compare("MSETNX", f"{key}:a", "one", f"{key}:b", "two")
        elif command == "incrbyfloat":
            compare("SET", key, "0.1")
            compare("INCRBYFLOAT", key, "0.2")
        else:
            compare("SET", f"{key}:a", "abcdef")
            compare("SET", f"{key}:b", "acbdef")
            compare("LCS", f"{key}:a", f"{key}:b", "IDX", "WITHMATCHLEN")
    elif command in {
        "getbit",
        "setbit",
        "bitcount",
        "bitpos",
        "bitop",
        "bitfield",
        "bitfield_ro",
    }:
        key = f"resp3:{command}:bitmap"
        compare("SET", key, "abc")
        if command == "getbit":
            compare("GETBIT", key, "0")
        elif command == "setbit":
            compare("SETBIT", key, "0", "1")
        elif command == "bitcount":
            compare("BITCOUNT", key, "0", "-1", "BYTE")
        elif command == "bitpos":
            compare("BITPOS", key, "1", "0", "-1", "BYTE")
        elif command == "bitop":
            compare("BITOP", "OR", f"{key}:dest", key, key)
        elif command == "bitfield":
            compare("BITFIELD", key, "SET", "u8", "0", "5", "GET", "u8", "0")
        else:
            compare("BITFIELD_RO", key, "GET", "u8", "0")
    elif command in {"pfadd", "pfcount", "pfmerge", "pfdebug"}:
        key = f"resp3:{command}:hll"
        compare("PFADD", key, "one", "two")
        if command == "pfadd":
            compare("PFADD", key, "three")
        elif command == "pfcount":
            compare("PFCOUNT", key)
        elif command == "pfmerge":
            compare("PFMERGE", f"{key}:destination", key)
        else:
            compare("PFDEBUG", "ENCODING", key)
            compare("PFDEBUG", "TODENSE", key)
            compare("PFDEBUG", "GETREG", key)
    elif command in ("eval_ro", "evalsha", "evalsha_ro"):
        script = "redis.setresp(3); return {double=1.25}"
        if command == "eval_ro":
            compare("EVAL_RO", script, "0")
        else:
            digest, _ = compare("SCRIPT", "LOAD", script)
            compare(command.upper(), digest, "0")
    elif command == "hget":
        compare("HGET", "resp3:missing-hash", "field")
    elif command == "hmget":
        compare("HMGET", "resp3:missing-hash", "field", "other")
    elif command == "mget":
        compare("MGET", "resp3:missing-one", "resp3:missing-two")
    elif command == "lindex":
        compare("LINDEX", "resp3:missing-list", "0")
    elif command == "lpop":
        compare("LPOP", "resp3:missing-list")
    elif command == "rpop":
        compare("RPOP", "resp3:missing-list")
    elif command == "lmove":
        compare("LMOVE", "resp3:missing-source", "resp3:missing-dest", "LEFT", "RIGHT")
    elif command == "blmove":
        compare(
            "BLMOVE",
            "resp3:missing-source",
            "resp3:missing-dest",
            "LEFT",
            "RIGHT",
            "0.001",
        )
    elif command == "blpop":
        compare("BLPOP", "resp3:missing-list", "0.001")
    elif command == "brpop":
        compare("BRPOP", "resp3:missing-list", "0.001")
    elif command == "set":
        key = "resp3:set-get"
        compare("SET", key, "new", "GET")
        compare("SET", key, "updated", "GET")
    elif command in ("bzpopmin", "bzpopmax"):
        key = f"resp3:{command}"
        compare("ZADD", key, "1.5", "member")
        compare(command.upper(), key, "0.01")
        compare(command.upper(), key, "0.01")
    elif command == "hincrbyfloat":
        compare("HINCRBYFLOAT", "resp3:float-hash", "field", "0.25")
    elif command == "zadd":
        compare("ZADD", "resp3:zadd-incr", "INCR", "1.25", "member")
    elif command == "zmscore":
        compare("ZADD", "resp3:zmscore", "1.25", "one", "2.5", "two")
        compare("ZMSCORE", "resp3:zmscore", "one", "missing", "two")
    elif command in ("zrank", "zrevrank"):
        key = f"resp3:{command}"
        compare("ZADD", key, "1.25", "one", "2.5", "two")
        compare(command.upper(), key, "one", "WITHSCORE")
        compare(command.upper(), key, "missing")
    elif command in (
        "zrange",
        "zrangebyscore",
        "zrevrange",
        "zrevrangebyscore",
    ):
        key = f"resp3:{command}"
        compare("ZADD", key, "1.25", "one", "2.5", "two")
        if command == "zrange":
            compare("ZRANGE", key, "0", "-1", "WITHSCORES")
        elif command == "zrangebyscore":
            compare("ZRANGEBYSCORE", key, "-inf", "+inf", "WITHSCORES")
        elif command == "zrevrange":
            compare("ZREVRANGE", key, "0", "-1", "WITHSCORES")
        else:
            compare("ZREVRANGEBYSCORE", key, "+inf", "-inf", "WITHSCORES")
    elif command in ("zpopmin", "zpopmax"):
        key = f"resp3:{command}"
        compare("ZADD", key, "1.25", "one", "2.5", "two", "3.75", "three")
        compare(command.upper(), key)
        compare(command.upper(), key, "1")
        compare("ZADD", key, "4", "four", "5", "five")
        compare(command.upper(), key, "3")
        compare(command.upper(), key)
    elif command == "xread":
        compare("XREAD", "STREAMS", "resp3:empty-stream", "0-0")
    else:
        raise RuntimeError(f"missing RESP3 differential case for {command}")


def resp3_diff(kvd_addr, redis_addr):
    kvd, redis = Client(kvd_addr), Client(redis_addr)
    setup_pair(kvd, redis)
    covered_commands = {"hello"}
    count = 1

    def compare(*args):
        nonlocal count
        label = " ".join(map(str, args))
        left, right = kvd.call(*args), redis.call(*args)
        equal(label, normalized_reply(args, left), normalized_reply(args, right))
        compare_frames(label, kvd, redis, normalized_fields(args))
        count += 1
        return left, right

    compare("CONFIG", "GET", "maxmemory")
    compare("CONFIG", "GET", "maxmemory-policy")
    covered_commands.add("config")
    compare("HSET", "resp3:h", "a", "1", "b", "2")
    compare("HGETALL", "resp3:h")
    compare("HGETALL", "resp3:empty-hash")
    covered_commands.add("hgetall")
    compare("ZADD", "resp3:z", "1.25", "a", "2.5", "b")
    compare(
        "EVAL",
        "redis.setresp(3); return {redis.call('hgetall', KEYS[1]), "
        "redis.call('zscore', KEYS[2], ARGV[1]), true, false}",
        "2",
        "resp3:h",
        "resp3:z",
        "a",
    )
    compare("EVAL", "redis.setresp(3); return {map={a='v'}}", "0")
    compare("EVAL", "redis.setresp(3); return {set={a=true,b=true}}", "0")
    compare("EVAL", "redis.setresp(3); return {double=1.25}", "0")
    compare("EVAL", "redis.setresp(3); return nil", "0")
    lua_zpop_key = "resp3:lua-zpop"
    compare(
        "ZADD",
        lua_zpop_key,
        "1.25",
        "one",
        "2.5",
        "two",
        "3.75",
        "three",
    )
    lua_flat, _ = compare(
        "EVAL", "return redis.call('ZPOPMIN', KEYS[1])", "1", lua_zpop_key
    )
    if lua_flat != [b"one", b"1.25"]:
        raise RuntimeError(f"Lua ZPOPMIN default reply was not flat RESP2: {lua_flat!r}")
    lua_flat_count, _ = compare(
        "EVAL", "return redis.call('ZPOPMIN', KEYS[1], 2)", "1", lua_zpop_key
    )
    if lua_flat_count != [b"two", b"2.5", b"three", b"3.75"]:
        raise RuntimeError(
            f"Lua ZPOPMIN count reply was not flat RESP2: {lua_flat_count!r}"
        )
    lua_empty, _ = compare(
        "EVAL", "return redis.call('ZPOPMIN', KEYS[1])", "1", lua_zpop_key
    )
    if lua_empty != []:
        raise RuntimeError(f"Lua ZPOPMIN empty reply was not an empty array: {lua_empty!r}")
    compare("ZADD", lua_zpop_key, "4", "four", "5", "five")
    lua_resp3_flat, _ = compare(
        "EVAL",
        "redis.setresp(3); return redis.call('ZPOPMIN', KEYS[1])",
        "1",
        lua_zpop_key,
    )
    if lua_resp3_flat != [b"four", 4.0]:
        raise RuntimeError(
            f"Lua ZPOPMIN setresp(3) no-count reply differs: {lua_resp3_flat!r}"
        )
    lua_resp3_pairs, _ = compare(
        "EVAL",
        "redis.setresp(3); return redis.call('ZPOPMIN', KEYS[1], 1)",
        "1",
        lua_zpop_key,
    )
    if lua_resp3_pairs != [[b"five", 5.0]]:
        raise RuntimeError(
            f"Lua ZPOPMIN setresp(3) count reply differs: {lua_resp3_pairs!r}"
        )
    covered_commands.add("eval")
    score_left, score_right = compare("ZSCORE", "resp3:z", "a")
    if not isinstance(score_left, float):
        raise RuntimeError("ZSCORE was not a RESP3 double")
    compare("ZSCORE", "resp3:z", "missing")
    covered_commands.add("zscore")
    incremented, _ = compare("ZINCRBY", "resp3:z", "0.5", "a")
    if not isinstance(incremented, float):
        raise RuntimeError("ZINCRBY was not a RESP3 double")
    covered_commands.add("zincrby")
    left, right = compare("ZRANGE", "resp3:z", "0", "-1", "WITHSCORES")
    if left != right or any(not isinstance(pair[1], float) for pair in left):
        raise RuntimeError(f"ZRANGE WITHSCORES shape differs: {left!r} {right!r}")
    covered_commands.add("zrange")
    compare("XADD", "resp3:s", "1-0", "field", "value")
    left, right = compare("XREAD", "STREAMS", "resp3:s", "0-0")
    if left != right or not isinstance(left, dict):
        raise RuntimeError(f"XREAD did not return the same RESP3 map: {left!r} {right!r}")
    compare("XREAD", "STREAMS", "resp3:empty-stream", "0-0")
    covered_commands.add("xread")
    left, right = compare("XINFO", "STREAM", "resp3:s")
    if not isinstance(left, dict) or not isinstance(right, dict):
        raise RuntimeError("XINFO STREAM did not return a RESP3 map")
    for field in (b"length", b"last-generated-id", b"first-entry", b"last-entry"):
        equal(f"XINFO STREAM {field!r}", left.get(field), right.get(field))
    compare("XGROUP", "CREATE", "resp3:s", "g", "0-0")
    left, right = compare("XINFO", "GROUPS", "resp3:s")
    if left != right or not isinstance(left[0], dict):
        raise RuntimeError(f"XINFO GROUPS shape differs: {left!r} {right!r}")
    compare("XREADGROUP", "GROUP", "g", "consumer", "STREAMS", "resp3:s", ">")
    compare(
        "XREADGROUP",
        "GROUP",
        "g",
        "consumer",
        "COUNT",
        "1",
        "BLOCK",
        "1",
        "STREAMS",
        "resp3:s",
        ">",
    )
    covered_commands.add("xreadgroup")
    left, right = compare("XINFO", "CONSUMERS", "resp3:s", "g")
    if not isinstance(left[0], dict) or not isinstance(right[0], dict):
        raise RuntimeError("XINFO CONSUMERS elements were not RESP3 maps")
    equal("XINFO CONSUMERS names", left[0].get(b"name"), right[0].get(b"name"))
    compare("XGROUP", "CREATE", "resp3:s", "g2", "1-0")
    compare("XINFO", "GROUPS", "resp3:s")
    covered_commands.add("xinfo")
    compare("XADD", "resp3:s", "2-0", "field", "next")
    compare("XREADGROUP", "GROUP", "g2", "consumer2", "STREAMS", "resp3:s", ">")
    compare("XINFO", "GROUPS", "resp3:s")
    if compare("GET", "resp3:missing")[0] is not None:
        raise RuntimeError("missing GET did not return RESP3 null")
    covered_commands.add("get")
    table = command_table()
    missing_cases = RESP3_SHAPE_CASES - set(table)
    if missing_cases:
        raise RuntimeError(
            "RESP3 differential cases missing from the command table: "
            + ", ".join(sorted(missing_cases))
        )
    generated = [name for name in table if name in RESP3_SHAPE_CASES]
    for command in generated:
        if command not in covered_commands:
            run_shape_case(command, compare)
            covered_commands.add(command)
    if set(generated) != covered_commands.intersection(RESP3_SHAPE_CASES):
        raise RuntimeError("generated RESP3 command list was not fully exercised")
    count_types = dict(kvd.type_counts)
    count_types["generated_commands"] = len(generated)
    count_types["generated_command_names"] = generated
    return kvd, redis, count, count_types


def tracking_diff(kvd_addr, redis_addr):
    clients = []
    for address in (kvd_addr, redis_addr):
        tracked, writer = Client(address), Client(address)
        setup_pair(tracked, writer)
        clients.append((tracked, writer))
    count = 0

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "ON")
        tracked.call("GET", "track:default")
        writer.call("SET", "track:default", "v")
    payloads = [push(tracked, "default") for tracked, _ in clients]
    equal("default invalidation", payloads[0], payloads[1])
    compare_frames("default invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        writer.call("SETBIT", "track:bitmap", "7", "1")
        tracked.call("CLIENT", "TRACKING", "ON")
        tracked.call("GETBIT", "track:bitmap", "7")
        writer.call("SETBIT", "track:bitmap", "8", "1")
    payloads = [push(tracked, "bitmap") for tracked, _ in clients]
    equal("bitmap invalidation", payloads[0], payloads[1])
    compare_frames("bitmap invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        writer.call("PFADD", "track:hll", "one")
        writer.call("PFCOUNT", "track:hll")
        tracked.call("CLIENT", "TRACKING", "ON")
        tracked.call("PFCOUNT", "track:hll")
        writer.call("PFADD", "track:hll", "two")
    payloads = [push(tracked, "HyperLogLog") for tracked, _ in clients]
    equal("HyperLogLog invalidation", payloads[0], payloads[1])
    compare_frames("HyperLogLog invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        writer.call("PFADD", "track:hll-cache", "one")
        tracked.call("CLIENT", "TRACKING", "ON")
        tracked.call("GET", "track:hll-cache")
        writer.call("PFCOUNT", "track:hll-cache")
    payloads = [push(tracked, "HyperLogLog cache") for tracked, _ in clients]
    equal("HyperLogLog cache invalidation", payloads[0], payloads[1])
    compare_frames("HyperLogLog cache invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        tracked.call("CLIENT", "TRACKING", "ON", "NOLOOP")
        tracked.call("GET", "track:noloop")
        tracked.call("SET", "track:noloop", "self")
        if tracked.has_reply():
            raise RuntimeError("NOLOOP emitted an invalidation for its own write")
        tracked.call("GET", "track:noloop")
        writer.call("SET", "track:noloop", "other")
    payloads = [push(tracked, "NOLOOP") for tracked, _ in clients]
    equal("NOLOOP invalidation", payloads[0], payloads[1])
    compare_frames("NOLOOP invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        tracked.call("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "prefix:")
        writer.call("SET", "prefix:key", "v")
    payloads = [push(tracked, "BCAST") for tracked, _ in clients]
    equal("BCAST invalidation", payloads[0], payloads[1])
    compare_frames("BCAST invalidation", clients[0][0], clients[1][0])
    count += 1
    for tracked, writer in clients:
        writer.call("SET", "no-prefix:key", "v")
        if tracked.has_reply():
            raise RuntimeError("BCAST invalidated a nonmatching prefix")

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        tracked.call("CLIENT", "TRACKING", "ON", "OPTIN")
        tracked.call("GET", "track:optin")
        writer.call("SET", "track:optin", "untracked")
        if tracked.has_reply():
            raise RuntimeError("OPTIN tracked an unarmed command")
        tracked.call("CLIENT", "CACHING", "YES")
        tracked.call("GET", "track:optin")
        writer.call("SET", "track:optin", "tracked")
    payloads = [push(tracked, "OPTIN") for tracked, _ in clients]
    equal("OPTIN invalidation", payloads[0], payloads[1])
    compare_frames("OPTIN invalidation", clients[0][0], clients[1][0])
    count += 1

    for tracked, writer in clients:
        tracked.call("CLIENT", "TRACKING", "OFF")
        tracked.call("CLIENT", "TRACKING", "ON")
        tracked.call("GET", "track:flush")
        writer.call("FLUSHALL")
    payloads = [push(tracked, "FLUSHALL") for tracked, _ in clients]
    equal("FLUSHALL invalidation", payloads[0], payloads[1])
    if payloads[0] is not None:
        raise RuntimeError(f"FLUSHALL did not use a null invalidation payload: {payloads[0]!r}")
    compare_frames("FLUSHALL invalidation", clients[0][0], clients[1][0])
    count += 1
    return count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    args = parser.parse_args()
    kvd, redis, commands, counts = resp3_diff(args.kvd, args.redis)
    type_names = {
        "map": "maps",
        "set": "sets",
        "null": "nulls",
        "double": "doubles",
        "boolean": "booleans",
        "push": "pushes",
    }
    type_counts = " ".join(
        f"{type_names[kind]}={counts.get(kind, 0)}" for kind in type_names
    )
    print(
        "RESP3 differential: PASS "
        f"({commands} commands; generated={counts['generated_commands']}; {type_counts})"
    )
    print(
        "tracking differential: PASS "
        f"({tracking_diff(args.kvd, args.redis)} invalidation cases; pushes=8)"
    )


if __name__ == "__main__":
    main()
