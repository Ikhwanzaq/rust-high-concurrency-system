#!/usr/bin/env python3
"""Compare Strings, Bitmap, and HyperLogLog commands with Redis 7.4."""

import argparse
import random
import socket
import time


class RespError(str):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=30)
        self.socket.settimeout(30)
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


def require_oom(label, reply):
    if not isinstance(reply, RespError) or not str(reply).startswith("OOM"):
        raise RuntimeError(f"{label} did not return OOM: {normalized(reply)!r}")


class Differential:
    def __init__(self, kvd, redis):
        self.kvd = kvd
        self.redis = redis
        self.comparisons = 0

    def compare(self, label, *args):
        left = self.kvd.call(*args)
        right = self.redis.call(*args)
        self.comparisons += 1
        if normalized(left) != normalized(right):
            raise RuntimeError(
                f"{label} differs: KVD={normalized(left)!r} "
                f"Redis={normalized(right)!r} args={args!r}"
            )
        return left

    def raw(self, label, key):
        return self.compare(label, "GET", key)

    def generated(self, rng, count):
        keys = [f"generated:{index}" for index in range(16)]
        hll_keys = [f"generated:hll:{index}" for index in range(8)]
        for index in range(count):
            category = index % 10
            key = keys[rng.randrange(len(keys))]
            if category == 0:
                self.compare(
                    f"generated string {index}",
                    "SET",
                    key,
                    f"value:{rng.randrange(10_000)}",
                )
                self.compare(
                    f"generated append {index}",
                    "APPEND",
                    key,
                    f":tail:{index}",
                )
                self.compare(f"generated strlen {index}", "STRLEN", key)
            elif category == 1:
                offset = rng.choice((0, 7, 8, rng.randrange(1, 512)))
                self.compare(
                    f"generated setrange {index}",
                    "SETRANGE",
                    key,
                    offset,
                    f"r{index}",
                )
                self.compare(f"generated getrange {index}", "GETRANGE", key, 0, -1)
            elif category == 2:
                offset = rng.choice((0, 7, 8, rng.randrange(1, 512)))
                bit = rng.randrange(2)
                self.compare(f"generated setbit {index}", "SETBIT", key, offset, bit)
                self.compare(f"generated getbit {index}", "GETBIT", key, offset)
            elif category == 3:
                start = rng.randrange(-20, 20)
                end = rng.randrange(-20, 20)
                mode = rng.choice(((), ("BYTE",), ("BIT",)))
                self.compare(f"generated bitcount {index}", "BITCOUNT", key, start, end, *mode)
            elif category == 4:
                mode = rng.choice(((), ("BYTE",), ("BIT",)))
                self.compare(
                    f"generated bitpos {index}",
                    "BITPOS",
                    key,
                    rng.randrange(2),
                    rng.randrange(-8, 8),
                    rng.randrange(-8, 8),
                    *mode,
                )
            elif category == 5:
                self.compare(
                    f"generated bitfield {index}",
                    "BITFIELD",
                    key,
                    "OVERFLOW",
                    rng.choice(("WRAP", "SAT", "FAIL")),
                    "INCRBY",
                    "u8",
                    rng.randrange(0, 64),
                    rng.randrange(-300, 300),
                )
            else:
                if category == 6:
                    hll_key = hll_keys[rng.randrange(len(hll_keys))]
                    self.compare(
                        f"generated pfadd {index}",
                        "PFADD",
                        hll_key,
                        f"member:{rng.randrange(64)}",
                    )
                    self.compare(f"generated pfcount {index}", "PFCOUNT", hll_key)
                elif category == 7:
                    hll_key = hll_keys[rng.randrange(len(hll_keys))]
                    peer_key = hll_keys[rng.randrange(len(hll_keys))]
                    self.compare(
                        f"generated pfmerge {index}",
                        "PFMERGE",
                        f"generated:hll:merge:{index}",
                        hll_key,
                        peer_key,
                    )
                elif category == 8:
                    peer = keys[rng.randrange(len(keys))]
                    self.compare(
                        f"generated lcs {index}",
                        "LCS",
                        key,
                        peer,
                        "IDX",
                        "WITHMATCHLEN",
                    )
                else:
                    self.compare(
                        f"generated msetnx {index}",
                        "MSETNX",
                        key,
                        f"nx:{index}",
                        f"{key}:other",
                        f"other:{index}",
                    )
                    self.compare(f"generated getex {index}", "GETEX", key, "PERSIST")


def strings_cases(diff):
    diff.compare("FLUSHDB", "FLUSHDB")
    for command in (
        ("BITOP", "OR", "dest", "source:a", "source:b"),
        ("PFMERGE", "dest", "source:a", "source:b"),
        ("PFCOUNT", "source:a", "source:b"),
        ("MSETNX", "key:a", "one", "key:b", "two"),
        ("LCS", "source:a", "source:b"),
    ):
        diff.compare(
            f"COMMAND GETKEYS {command[0]}",
            "COMMAND",
            "GETKEYS",
            *command,
        )
    for label, command, *args in (
        ("APPEND create", "APPEND", "s:append", "ab"),
        ("APPEND existing", "APPEND", "s:append", "c"),
        ("STRLEN", "STRLEN", "s:append"),
        ("GETRANGE negative", "GETRANGE", "s:append", "-2", "-1"),
        ("SUBSTR alias", "SUBSTR", "s:append", "0", "1"),
        ("SETRANGE hole", "SETRANGE", "s:range", "8", "x"),
        ("GET range hole", "GET", "s:range"),
        ("GETSET create", "GETSET", "s:getset", "old"),
        ("GETSET replace", "GETSET", "s:getset", "new"),
        ("GETDEL missing", "GETDEL", "s:missing"),
        ("GETDEL existing", "GETDEL", "s:getset"),
        ("SETNX create", "SETNX", "s:nx", "first"),
        ("SETNX existing", "SETNX", "s:nx", "second"),
        ("SETEX", "SETEX", "s:setex", "30", "value"),
        ("PSETEX", "PSETEX", "s:psetex", "30000", "value"),
        ("MSETNX create", "MSETNX", "s:msetnx:a", "a", "s:msetnx:b", "b"),
        ("MSETNX conflict", "MSETNX", "s:msetnx:b", "changed", "s:msetnx:c", "c"),
        ("MGET MSETNX", "MGET", "s:msetnx:a", "s:msetnx:b", "s:msetnx:c"),
        ("SET NX GET miss", "SET", "s:setopts", "one", "NX", "GET"),
        ("SET NX GET conflict", "SET", "s:setopts", "two", "NX", "GET"),
        ("SET XX GET", "SET", "s:setopts", "three", "XX", "GET"),
        ("SET XX missing GET", "SET", "s:missing-set", "x", "XX", "GET"),
        ("SET KEEPTTL", "SET", "s:keep", "v", "EX", "3600"),
        ("SET replace KEEPTTL", "SET", "s:keep", "v2", "KEEPTTL"),
        ("GETEX EX", "GETEX", "s:keep", "EX", "1800"),
        ("GETEX PX", "GETEX", "s:keep", "PX", "600000"),
        ("GETEX EXAT", "GETEX", "s:keep", "EXAT", int(time.time()) + 600),
        ("GETEX PERSIST", "GETEX", "s:keep", "PERSIST"),
        ("GETEX PXAT", "GETEX", "s:keep", "PXAT", int(time.time() * 1000) + 600_000),
        ("SET PX", "SET", "s:px", "v", "PX", "600000"),
        ("SET EXAT", "SET", "s:exat", "v", "EXAT", int(time.time()) + 600),
        ("SET PXAT", "SET", "s:pxat", "v", "PXAT", int(time.time() * 1000) + 600_000),
        ("float 0.1 + 0.2", "SET", "s:float", "0.1"),
        ("float increment 0.2", "INCRBYFLOAT", "s:float", "0.2"),
        ("float negative zero", "SET", "s:negative-zero", "-0"),
        ("float increment zero", "INCRBYFLOAT", "s:negative-zero", "0"),
        ("float exponent", "SET", "s:large-float", "1e308"),
        ("float add zero", "INCRBYFLOAT", "s:large-float", "0"),
        ("float overflow", "INCRBYFLOAT", "s:large-float", "1e308"),
        ("float invalid", "SET", "s:infinite", "inf"),
        ("float infinity reject", "INCRBYFLOAT", "s:infinite", "1"),
    ):
        diff.compare(label, command, *args)
    for offset in (0, 7, 8):
        diff.compare("SETRANGE edge offset", "SETRANGE", "s:edge", offset, "z")
    require_oom(
        "SETRANGE 512MiB OOM before allocation",
        diff.kvd.call("SETRANGE", "s:edge:large", 512 * 1024 * 1024 - 1, "x"),
    )
    diff.compare("SETRANGE 512MiB OOM leaves key absent", "GET", "s:edge:large")
    diff.compare(
        "SETRANGE above 512MiB limit",
        "SETRANGE",
        "s:oversize",
        512 * 1024 * 1024,
        "x",
    )
    for command, args in (
        ("SET", ("s:lcs:a", "abcdxyz")),
        ("SET", ("s:lcs:b", "acbexya")),
        ("LCS", ("s:lcs:a", "s:lcs:b")),
        ("LCS", ("s:lcs:a", "s:lcs:b", "LEN")),
        ("LCS", ("s:lcs:a", "s:lcs:b", "IDX")),
        ("LCS", ("s:lcs:a", "s:lcs:b", "IDX", "WITHMATCHLEN")),
        ("LCS", ("s:lcs:a", "s:lcs:b", "MINMATCHLEN", "2", "WITHMATCHLEN", "IDX")),
    ):
        diff.compare(f"{command} {args!r}", command, *args)
    diff.compare("string WRONGTYPE fixture", "HSET", "s:wrongtype", "field", "value")
    diff.compare("string WRONGTYPE", "APPEND", "s:wrongtype", "x")
    diff.compare("SET overwrite fixture", "HSET", "s:set-overwrite", "field", "value")
    diff.compare("SET overwrites non-string", "SET", "s:set-overwrite", "value")
    diff.compare("SET overwrite verify", "GET", "s:set-overwrite")
    diff.compare("SET NX fixture", "HSET", "s:set-nx", "field", "value")
    diff.compare("SET NX existing non-string", "SET", "s:set-nx", "replacement", "NX")
    diff.compare("SET NX preserves non-string", "HGET", "s:set-nx", "field")
    diff.compare("SET XX fixture", "HSET", "s:set-xx", "field", "value")
    diff.compare("SET XX existing non-string", "SET", "s:set-xx", "replacement", "XX")
    diff.compare("SET XX overwrite verify", "GET", "s:set-xx")


def bitmap_cases(diff):
    for bit in (0, 7, 8, 15, 31, 63, 64):
        diff.compare("SETBIT edge", "SETBIT", "bitmap:edge", bit, bit % 2)
        diff.compare("GETBIT edge", "GETBIT", "bitmap:edge", bit)
    require_oom(
        "SETBIT 512MiB offset OOM before allocation",
        diff.kvd.call("SETBIT", "bitmap:large", 2**32 - 1, 1),
    )
    diff.compare("SETBIT 512MiB OOM leaves key absent", "GET", "bitmap:large")
    diff.compare("SETBIT over-limit offset", "SETBIT", "bitmap:over-limit", 2**32, 1)
    for args in (
        ("BITCOUNT", "bitmap:edge"),
        ("BITCOUNT", "bitmap:edge", "0", "-1"),
        ("BITCOUNT", "bitmap:edge", "0", "7", "BYTE"),
        ("BITCOUNT", "bitmap:edge", "1", "31", "BIT"),
        ("BITCOUNT", "bitmap:edge", "-4", "-1", "BIT"),
        ("BITPOS", "bitmap:edge", "1"),
        ("BITPOS", "bitmap:edge", "0"),
        ("BITPOS", "bitmap:edge", "0", "0", "-1"),
        ("BITPOS", "bitmap:edge", "1", "0", "1", "BYTE"),
        ("BITPOS", "bitmap:edge", "0", "0", "63", "BIT"),
    ):
        diff.compare(f"{args[0]} {args[1:]!r}", *args)
    diff.compare("bitmap WRONGTYPE fixture", "HSET", "bitmap:wrongtype", "field", "value")
    diff.compare("bitmap WRONGTYPE", "GETBIT", "bitmap:wrongtype", "0")
    for key, value in (("bitmap:a", b"\x81\x10"), ("bitmap:b", b"\x11\xff")):
        diff.compare("bitmap fixture", "SET", key, value)
    for operation in ("AND", "OR", "XOR", "NOT"):
        sources = ("bitmap:a",) if operation == "NOT" else ("bitmap:a", "bitmap:b")
        diff.compare("BITOP", "BITOP", operation, "bitmap:result", *sources)
        diff.compare("BITOP result", "GET", "bitmap:result")
    diff.compare("BITOP empty AND", "BITOP", "AND", "bitmap:empty", "bitmap:missing")
    diff.compare("BITOP empty result DEL", "GET", "bitmap:empty")
    for args in (
        ("BITFIELD", "bitmap:field", "SET", "u8", "0", "250"),
        ("BITFIELD", "bitmap:field", "OVERFLOW", "WRAP", "INCRBY", "u8", "0", "10"),
        ("BITFIELD", "bitmap:field", "OVERFLOW", "SAT", "INCRBY", "i8", "8", "200"),
        ("BITFIELD", "bitmap:field", "OVERFLOW", "FAIL", "INCRBY", "i8", "8", "1"),
        ("BITFIELD", "bitmap:field", "GET", "u63", "#1"),
        ("BITFIELD", "bitmap:field", "GET", "i64", "0"),
        ("BITFIELD_RO", "bitmap:field", "GET", "i64", "0"),
    ):
        diff.compare(f"{args[0]} {args[1:]!r}", *args)


def hll_cases(diff, peer):
    rng = random.Random(0x484c4c)
    diff.compare("PFADD create", "PFADD", "hll:sparse", "one")
    diff.compare("PFADD repeated", "PFADD", "hll:sparse", "one")
    diff.compare("PFADD batch", "PFADD", "hll:sparse", *[f"item:{i}" for i in range(2, 20)])
    sparse_value = diff.compare("PFADD raw bytes", "GET", "hll:sparse")
    diff.compare("PFDEBUG sparse encoding", "PFDEBUG", "ENCODING", "hll:sparse")
    diff.compare("PFCOUNT single", "PFCOUNT", "hll:sparse")
    diff.compare("PFDEBUG GETREG", "PFDEBUG", "GETREG", "hll:sparse")
    diff.compare("PFDEBUG dense encoding", "PFDEBUG", "ENCODING", "hll:sparse")
    diff.compare("PFDEBUG TODENSE idempotent", "PFDEBUG", "TODENSE", "hll:sparse")
    diff.compare("PFDEBUG TODENSE sparse fixture", "SET", "hll:todense", sparse_value)
    diff.compare("PFDEBUG TODENSE converts sparse", "PFDEBUG", "TODENSE", "hll:todense")
    diff.compare("PFDEBUG TODENSE dense encoding", "PFDEBUG", "ENCODING", "hll:todense")
    diff.compare("PFDEBUG TODENSE dense bytes", "GET", "hll:todense")
    diff.compare("PFDEBUG TODENSE remains idempotent", "PFDEBUG", "TODENSE", "hll:todense")
    diff.compare("HLL WRONGTYPE fixture", "SET", "hll:wrongtype", "ordinary string")
    diff.compare("HLL WRONGTYPE", "PFCOUNT", "hll:wrongtype")
    corrupt = bytearray(17)
    corrupt[:5] = b"HYLL\x01"
    corrupt[15] = 0x80
    corrupt[16] = 0xC0
    diff.compare("HLL corrupt fixture", "SET", "hll:corrupt", bytes(corrupt))
    diff.compare("HLL INVALIDOBJ", "PFCOUNT", "hll:corrupt")
    dense_high_register = bytearray(16 + (1 << 14) * 6 // 8)
    dense_high_register[:5] = b"HYLL\x00"
    dense_high_register[15] = 0x80
    dense_high_register[16] = 0x3F
    diff.compare(
        "HLL dense register 63 fixture",
        "SET",
        "hll:dense-high-register",
        bytes(dense_high_register),
    )
    diff.compare("HLL dense register 63 PFCOUNT", "PFCOUNT", "hll:dense-high-register")

    threshold_key = "hll:promotion"
    dense_at = None
    inserted = 0
    for batch in range(1, 101):
        elements = [f"promotion:{inserted + offset}" for offset in range(50)]
        inserted += len(elements)
        diff.compare(f"PFADD promotion batch {batch}", "PFADD", threshold_key, *elements)
        raw = diff.compare(f"PFADD promotion bytes {batch}", "GET", threshold_key)
        if raw[4] == 0:
            dense_at = inserted
            break
    if dense_at is None:
        raise RuntimeError("HLL did not promote from sparse to dense within 5,000 inserts")

    diff.compare("PFADD sparse peer", "PFADD", "hll:merge:sparse", "sparse-member")
    diff.compare(
        "PFADD dense peer",
        "PFADD",
        "hll:merge:dense",
        *[f"dense-member:{i}" for i in range(5_000)],
    )
    diff.compare(
        "PFMERGE mixed encodings",
        "PFMERGE",
        "hll:merge:result",
        "hll:merge:sparse",
        "hll:merge:dense",
    )
    diff.compare("PFMERGE raw bytes", "GET", "hll:merge:result")
    diff.compare("PFCOUNT mixed union", "PFCOUNT", "hll:merge:result")
    diff.compare("PFCOUNT three-key union", "PFCOUNT", "hll:sparse", "hll:promotion", "hll:merge:dense")
    for index in range(300):
        key = f"hll:generated:{index % 13}"
        diff.compare(
            f"generated PFADD {index}",
            "PFADD",
            key,
            f"member:{rng.randrange(250)}",
            f"member:{rng.randrange(250)}",
        )
        diff.compare(f"generated PFCOUNT {index}", "PFCOUNT", key)

    checkpoints = {1, 2, 10, 100, 1_000, 10_000, 100_000, 1_000_000}
    large_key = "hll:one-million"
    inserted = 0
    chunk_size = 2_000
    while inserted < 1_000_000:
        next_checkpoint = min(value for value in checkpoints if value > inserted)
        end = min(inserted + chunk_size, next_checkpoint)
        diff.compare(
            f"PFADD large range {inserted}:{end}",
            "PFADD",
            large_key,
            *[f"distinct:{index}" for index in range(inserted, end)],
        )
        inserted = end
        if inserted in checkpoints:
            large_bytes = diff.compare("PFADD checkpoint bytes", "GET", large_key)
            diff.compare(f"PFCOUNT {inserted}", "PFCOUNT", large_key)

    imported_redis = "hll:from-kvd"
    diff.compare("SET KVD HLL bytes into Redis", "SET", imported_redis, large_bytes)
    left = diff.kvd.call("PFCOUNT", large_key)
    right = diff.redis.call("PFCOUNT", imported_redis)
    diff.comparisons += 1
    if normalized(left) != normalized(right):
        raise RuntimeError(f"KVD->Redis HLL import count differs: {left!r} {right!r}")

    redis_source = "hll:redis-source"
    diff.compare("Redis HLL source", "PFADD", redis_source, *[f"redis:{i}" for i in range(20_000)])
    redis_bytes = diff.redis.call("GET", redis_source)
    diff.kvd.call("SET", "hll:from-redis", redis_bytes)
    diff.comparisons += 1
    kvd_import_count = diff.kvd.call("PFCOUNT", "hll:from-redis")
    redis_source_count = diff.redis.call("PFCOUNT", redis_source)
    diff.comparisons += 1
    if normalized(kvd_import_count) != normalized(redis_source_count):
        raise RuntimeError("Redis->KVD HLL import count differs")

    dump_payload = diff.kvd.call("DUMP", large_key)
    if isinstance(dump_payload, RespError) or dump_payload is None:
        raise RuntimeError(f"KVD DUMP failed for HLL: {dump_payload!r}")
    restored = diff.redis.call("RESTORE", "hll:restored-from-kvd", 0, dump_payload, "REPLACE")
    diff.comparisons += 1
    if normalized(restored) != "OK":
        raise RuntimeError(f"Redis RESTORE of KVD HLL failed: {restored!r}")
    if diff.kvd.call("PFCOUNT", large_key) != diff.redis.call("PFCOUNT", "hll:restored-from-kvd"):
        raise RuntimeError("real Redis restore of KVD HLL DUMP payload differs")

    migrate_key = "hll:migrate"
    diff.compare("MIGRATE source fixture", "SET", migrate_key, large_bytes)
    migrated = diff.kvd.call("MIGRATE", "127.0.0.1", peer, migrate_key, 0, 5_000)
    diff.comparisons += 1
    if normalized(migrated) != "OK":
        raise RuntimeError(f"HLL MIGRATE failed: {migrated!r}")
    migrated_count = diff.redis.call("PFCOUNT", imported_redis)
    peer_count = Client(f"127.0.0.1:{peer}").call("PFCOUNT", migrate_key)
    diff.comparisons += 1
    if normalized(migrated_count) != normalized(peer_count):
        raise RuntimeError("HLL MIGRATE destination cardinality differs")

    return dense_at, inserted, diff.comparisons


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    parser.add_argument("--kvd-peer", required=True, type=int)
    args = parser.parse_args()
    diff = Differential(Client(args.kvd), Client(args.redis))
    strings_cases(diff)
    bitmap_cases(diff)
    diff.generated(random.Random(0x534248), 300)
    dense_at, distinct, _ = hll_cases(diff, args.kvd_peer)
    print(
        "strings_bits_hll_diff: PASS "
        f"comparisons={diff.comparisons} generated=300 "
        f"hll_distinct={distinct} dense_at_batch_count={dense_at}"
    )


if __name__ == "__main__":
    main()
