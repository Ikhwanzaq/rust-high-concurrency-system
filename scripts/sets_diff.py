#!/usr/bin/env python3
"""Compare Redis Set commands and SSCAN with Redis 7.4."""

import argparse
import socket


class RespError(str):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=10)
        self.socket.settimeout(10)
        self.buffer = bytearray()
        self.commands = 0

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

    def call(self, *args):
        parts = [
            value if isinstance(value, bytes) else str(value).encode()
            for value in args
        ]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.socket.sendall(request)
        self.commands += 1
        return self._read()


def normalized(value):
    if isinstance(value, RespError):
        return ("error", str(value))
    if isinstance(value, list):
        return [normalized(item) for item in value]
    return value


def require_equal(label, left, right):
    if normalized(left) != normalized(right):
        raise RuntimeError(
            f"{label} differs: KVD={normalized(left)!r} Redis={normalized(right)!r}"
        )


def compare(kvd, redis, label, *args, unordered=False):
    left, right = kvd.call(*args), redis.call(*args)
    if unordered and not isinstance(left, RespError) and not isinstance(right, RespError):
        left = sorted(left)
        right = sorted(right)
    require_equal(label, left, right)
    return left, right


def compare_error(kvd, redis, label, expected, *args):
    left, right = kvd.call(*args), redis.call(*args)
    for server, reply in (("KVD", left), ("Redis", right)):
        if not isinstance(reply, RespError) or expected not in reply:
            raise RuntimeError(
                f"{label}: {server} did not return {expected!r}: {normalized(reply)!r}"
            )


def scan_all(client, key, pattern=None, count=17):
    cursor = b"0"
    members = []
    for _ in range(20_000):
        args = ["SSCAN", key, cursor, "COUNT", count]
        if pattern is not None:
            args.extend(["MATCH", pattern])
        reply = client.call(*args)
        if not isinstance(reply, list) or len(reply) != 2:
            raise RuntimeError(f"SSCAN returned an invalid reply: {reply!r}")
        cursor, page = reply
        if not isinstance(cursor, bytes) or not cursor.isdigit():
            raise RuntimeError(f"SSCAN returned an invalid cursor: {cursor!r}")
        if not isinstance(page, list):
            raise RuntimeError(f"SSCAN returned an invalid page: {page!r}")
        members.extend(page)
        if cursor == b"0":
            return set(members)
    raise RuntimeError("SSCAN did not terminate within 20,000 pages")

def collection_scan_all(client, command, key, pattern=None, count=17, no_values=False):
    cursor = b"0"
    result = {}
    fields = set()
    for _ in range(20_000):
        args = [command, key, cursor, "COUNT", count]
        if pattern is not None:
            args.extend(["MATCH", pattern])
        if no_values:
            args.append("NOVALUES")
        reply = client.call(*args)
        if not isinstance(reply, list) or len(reply) != 2:
            raise RuntimeError(f"{command} returned an invalid reply: {reply!r}")
        cursor, page = reply
        if not isinstance(cursor, bytes) or not cursor.isdigit():
            raise RuntimeError(f"{command} returned an invalid cursor: {cursor!r}")
        if not isinstance(page, list):
            raise RuntimeError(f"{command} returned an invalid page: {page!r}")
        if command == "HSCAN" and no_values:
            fields.update(page)
        elif command == "SSCAN":
            fields.update(page)
        else:
            if len(page) % 2:
                raise RuntimeError(f"{command} returned an odd number of elements")
            for index in range(0, len(page), 2):
                value = page[index + 1]
                result[page[index]] = float(value) if command == "ZSCAN" else value
        if cursor == b"0":
            return fields if command == "SSCAN" or no_values else result
    raise RuntimeError(f"{command} did not terminate within 20,000 pages")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    args = parser.parse_args()
    kvd, redis = Client(args.kvd), Client(args.redis)
    compare(kvd, redis, "FLUSHDB", "FLUSHDB")
    comparisons = 1

    for label, command, *arguments in (
        ("SADD", "SADD", "set:a", "one", "two", "one"),
        ("SADD duplicate", "SADD", "set:a", "one"),
        ("SADD second set", "SADD", "set:b", "two", "three"),
        ("SADD overlap", "SADD", "set:b", "one"),
        ("SREM duplicate", "SREM", "set:a", "missing", "two", "two"),
        ("SMOVE", "SMOVE", "set:b", "set:a", "three"),
    ):
        compare(kvd, redis, label, command, *arguments)
        comparisons += 1

    compare(kvd, redis, "SADD empty-set fixture", "SADD", "set:empty", "member")
    compare(kvd, redis, "SREM deletes final member", "SREM", "set:empty", "member")
    compare(kvd, redis, "empty Set key deletion", "TYPE", "set:empty")
    comparisons += 3

    for label, command, *arguments in (
        ("SISMEMBER present", "SISMEMBER", "set:a", "one"),
        ("SISMEMBER missing", "SISMEMBER", "set:a", "missing"),
        ("SMISMEMBER", "SMISMEMBER", "set:a", "one", "missing", "three"),
        ("SCARD", "SCARD", "set:a"),
        ("SINTERCARD", "SINTERCARD", "2", "set:a", "set:b"),
        ("SINTERCARD LIMIT", "SINTERCARD", "2", "set:a", "set:b", "LIMIT", "1"),
    ):
        compare(kvd, redis, label, command, *arguments)
        comparisons += 1

    for client in (kvd, redis):
        client.call("SADD", "set:card:a", "one", "shared")
        client.call("SADD", "set:card:b", "shared", "two")
    compare(kvd, redis, "SINTERCARD overlap", "SINTERCARD", "2", "set:card:a", "set:card:b")
    compare(
        kvd,
        redis,
        "SINTERCARD LIMIT",
        "SINTERCARD",
        "2",
        "set:card:a",
        "set:card:b",
        "LIMIT",
        "1",
    )
    cardinality, _ = compare(
        kvd,
        redis,
        "SINTERCARD LIMIT 0 is unlimited",
        "SINTERCARD",
        "2",
        "set:card:a",
        "set:card:b",
        "LIMIT",
        "0",
    )
    if cardinality != 1:
        raise RuntimeError(f"SINTERCARD LIMIT 0 should count all matches: {cardinality!r}")
    comparisons += 3

    for label, command, *arguments in (
        ("SMEMBERS", "SMEMBERS", "set:a"),
        ("SINTER", "SINTER", "set:a", "set:b"),
        ("SUNION", "SUNION", "set:a", "set:b"),
        ("SDIFF", "SDIFF", "set:a", "set:b"),
    ):
        compare(kvd, redis, label, command, *arguments, unordered=True)
        comparisons += 1

    compare(kvd, redis, "SINTERSTORE", "SINTERSTORE", "set:intersection", "set:a", "set:b")
    compare(kvd, redis, "SUNIONSTORE", "SUNIONSTORE", "set:union", "set:a", "set:b")
    compare(kvd, redis, "SDIFFSTORE", "SDIFFSTORE", "set:difference", "set:a", "set:b")
    compare(kvd, redis, "SINTERSTORE result", "SMEMBERS", "set:intersection", unordered=True)
    compare(kvd, redis, "SUNIONSTORE result", "SMEMBERS", "set:union", unordered=True)
    compare(kvd, redis, "SDIFFSTORE result", "SMEMBERS", "set:difference", unordered=True)
    comparisons += 6

    for client in (kvd, redis):
        client.call("SADD", "set:pop", "only")
        client.call("SADD", "set:popzero", "only")
        client.call("SADD", "set:popcount", "only")
        client.call("SADD", "set:random", "only")
    compare(kvd, redis, "SPOP singleton", "SPOP", "set:pop")
    compare(kvd, redis, "SPOP zero count", "SPOP", "set:popzero", "0")
    compare(kvd, redis, "SPOP count singleton", "SPOP", "set:popcount", "3")
    compare(kvd, redis, "SRANDMEMBER singleton", "SRANDMEMBER", "set:random")
    compare(kvd, redis, "SRANDMEMBER positive count", "SRANDMEMBER", "set:random", "3")
    compare(kvd, redis, "SRANDMEMBER negative count", "SRANDMEMBER", "set:random", "-4")
    comparisons += 6

    members = [f"member-{index:03}".encode() for index in range(130)]
    for client in (kvd, redis):
        for start in range(0, len(members), 32):
            client.call("SADD", "set:scan", *members[start : start + 32])
    left = scan_all(kvd, "set:scan")
    right = scan_all(redis, "set:scan")
    require_equal("SSCAN full iteration", left, right)
    if left != set(members):
        raise RuntimeError(f"SSCAN missed members: expected=130 actual={len(left)}")
    filtered_left = scan_all(kvd, "set:scan", "member-0??")
    filtered_right = scan_all(redis, "set:scan", "member-0??")
    require_equal("SSCAN MATCH", filtered_left, filtered_right)
    if filtered_left != {member for member in members if member.startswith(b"member-0")}:
        raise RuntimeError("SSCAN MATCH omitted an expected member")
    for client in (kvd, redis):
        reply = client.call("SSCAN", "set:scan", "0", "COUNT", "5")
        if not isinstance(reply, list) or len(reply) != 2 or not reply[0].isdigit():
            raise RuntimeError(f"SSCAN cursor shape differs: {reply!r}")
    comparisons += 2

    fields = [f"field-{index:03}".encode() for index in range(130)]
    for client in (kvd, redis):
        for start in range(0, len(fields), 32):
            batch = fields[start : start + 32]
            hargs = ["HSET", "hash:scan"]
            for field in batch:
                hargs.extend([field, b"value"])
            client.call(*hargs)
            zargs = ["ZADD", "zset:scan"]
            for index, member in enumerate(batch, start):
                zargs.extend([str(index), member])
            client.call(*zargs)
    for command, key, expected in (
        ("HSCAN", "hash:scan", dict.fromkeys(fields, b"value")),
        ("ZSCAN", "zset:scan", dict.fromkeys(fields, None)),
    ):
        left = collection_scan_all(kvd, command, key)
        right = collection_scan_all(redis, command, key)
        if command == "ZSCAN":
            expected = {field: float(index) for index, field in enumerate(fields)}
        require_equal(f"{command} full iteration", left, right)
        if left != expected:
            raise RuntimeError(f"{command} omitted or changed members")
        comparisons += 1
    left_fields = collection_scan_all(
        kvd, "HSCAN", "hash:scan", pattern="field-0??", no_values=True
    )
    right_fields = collection_scan_all(
        redis, "HSCAN", "hash:scan", pattern="field-0??", no_values=True
    )
    require_equal("HSCAN MATCH NOVALUES", left_fields, right_fields)
    if left_fields != {field for field in fields if field.startswith(b"field-0")}:
        raise RuntimeError("HSCAN MATCH NOVALUES omitted fields")
    comparisons += 1

    def scan_keys(client, type_filter=None):
        cursor = b"0"
        keys = set()
        for _ in range(20_000):
            args = ["SCAN", cursor, "MATCH", "*:scan"]
            if type_filter is not None:
                args.extend(["TYPE", type_filter])
            reply = client.call(*args)
            if not isinstance(reply, list) or len(reply) != 2:
                raise RuntimeError(f"SCAN returned an invalid reply: {reply!r}")
            cursor, page = reply
            if not isinstance(cursor, bytes) or not cursor.isdigit():
                raise RuntimeError(f"SCAN returned an invalid cursor: {cursor!r}")
            keys.update(page)
            if cursor == b"0":
                return keys
        raise RuntimeError("SCAN did not terminate within 20,000 pages")

    left_sets = scan_keys(kvd, "set")
    right_sets = scan_keys(redis, "set")
    require_equal("SCAN TYPE set", left_sets, right_sets)
    if left_sets != {b"set:scan"}:
        raise RuntimeError(f"SCAN TYPE set returned unexpected keys: {left_sets!r}")
    comparisons += 1

    compare(kvd, redis, "TYPE set", "TYPE", "set:scan")
    compare(kvd, redis, "MULTI", "MULTI")
    compare(kvd, redis, "queued SADD", "SADD", "set:multi", "member")
    compare(kvd, redis, "queued SREM", "SREM", "set:multi", "member")
    compare(kvd, redis, "EXEC", "EXEC")
    compare(kvd, redis, "Lua SADD", "EVAL", "return redis.call('SADD', KEYS[1], ARGV[1])", "1", "set:lua", "member")
    comparisons += 6

    for client in (kvd, redis):
        client.call("SET", "string:key", "value")
    compare_error(kvd, redis, "SADD wrong type", "WRONGTYPE", "SADD", "string:key", "member")
    compare_error(kvd, redis, "SMEMBERS wrong type", "WRONGTYPE", "SMEMBERS", "string:key")
    compare_error(kvd, redis, "SADD arity", "wrong number of arguments", "SADD", "set:a")
    compare_error(kvd, redis, "SPOP negative count", "positive", "SPOP", "set:a", "-1")
    compare_error(
        kvd,
        redis,
        "SINTERCARD zero-key arity",
        "wrong number of arguments",
        "SINTERCARD",
        "0",
    )
    compare_error(
        kvd,
        redis,
        "SINTERCARD negative LIMIT",
        "LIMIT can't be negative",
        "SINTERCARD",
        "2",
        "set:card:a",
        "set:card:b",
        "LIMIT",
        "-1",
    )
    compare_error(kvd, redis, "SSCAN cursor", "cursor", "SSCAN", "set:a", "not-a-cursor")
    compare_error(
        kvd,
        redis,
        "SSCAN NOVALUES",
        "NOVALUES option can only be used in HSCAN",
        "SSCAN",
        "set:a",
        "0",
        "NOVALUES",
    )
    for client in (kvd, redis):
        client.call("ZADD", "zset:novalues", "1", "member")
    compare_error(
        kvd,
        redis,
        "ZSCAN NOVALUES",
        "NOVALUES option can only be used in HSCAN",
        "ZSCAN",
        "zset:novalues",
        "0",
        "NOVALUES",
    )
    comparisons += 9

    print(
        "Set/SCAN differential: PASS "
        f"({comparisons} comparisons; SSCAN members={len(left)}, "
        f"filtered={len(filtered_left)}; TCP commands={kvd.commands + redis.commands})"
    )


if __name__ == "__main__":
    main()
