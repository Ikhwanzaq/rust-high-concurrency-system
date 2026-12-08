#!/usr/bin/env python3
"""Compare KVD ACL categories and core authorization behavior with Redis 7.4."""

import argparse
import socket


class RespError(str):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=5)
        self.socket.settimeout(5)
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
                    self.buffer.extend(self.socket.recv(65536))
                value = bytes(self.buffer[:length])
                del self.buffer[: length + 2]
                return value.decode()
            return [self._read() for _ in range(length)]
        raise RuntimeError(f"unexpected RESP prefix {prefix!r}")

    def call(self, *args):
        parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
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
        raise RuntimeError(f"{label} differs: KVD={normalized(left)!r} Redis={normalized(right)!r}")

def error_messages(value):
    if isinstance(value, RespError):
        return [str(value)]
    if isinstance(value, list):
        return [message for item in value for message in error_messages(item)]
    return []

def require_error_contains(label, value, expected):
    if not any(expected in message for message in error_messages(value)):
        raise RuntimeError(f"{label} lacks expected error {expected!r}: {normalized(value)!r}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    args = parser.parse_args()
    kvd = Client(args.kvd)
    redis = Client(args.redis)
    test_users = (
        "acl-diff",
        "acl-read",
        "acl-write",
        "acl-lmove-read",
        "acl-lmove-write",
        "acl-lmove-both",
        "acl-set-read",
        "acl-set-write",
        "acl-set-store",
        "acl-set-store-no-read",
        "acl-set-move",
        "acl-bitmap-read",
        "acl-bitmap-write",
        "acl-hll-read",
        "acl-hll-write",
        "acl-coverage-read",
        "acl-coverage-write",
        "acl-coverage-store",
        "acl-coverage-rename",
    )
    for client in (kvd, redis):
        client.call("ACL", "DELUSER", *test_users)

    require_equal("default ACL GETUSER", kvd.call("ACL", "GETUSER", "default"), redis.call("ACL", "GETUSER", "default"))
    require_equal("default ACL LIST", kvd.call("ACL", "LIST"), redis.call("ACL", "LIST"))
    categories = kvd.call("ACL", "CAT")
    require_equal("ACL CAT categories", categories, redis.call("ACL", "CAT"))
    for category in ("all", "ALL", "@read", "missing"):
        require_equal(
            f"ACL CAT {category}",
            kvd.call("ACL", "CAT", category),
            redis.call("ACL", "CAT", category),
        )
    category_commands = {
        category: set(kvd.call("ACL", "CAT", category)) for category in categories
    }
    commands = set().union(*category_commands.values())
    category_count = 0
    for category in categories:
        kvd_commands = category_commands[category]
        redis_commands = set(redis.call("ACL", "CAT", category)) & commands
        if kvd_commands != redis_commands:
            raise RuntimeError(
                f"category @{category} differs: "
                f"KVD-only={sorted(kvd_commands - redis_commands)} "
                f"Redis-only={sorted(redis_commands - kvd_commands)}"
            )
        category_count += 1

    introspection_commands = {
        "client|help",
        "client|info",
        "client|kill",
        "client|list",
        "client|no-evict",
        "client|no-touch",
        "client|pause",
        "client|reply",
        "client|setinfo",
        "client|unblock",
        "client|unpause",
        "config|get",
        "config|help",
        "config|resetstat",
        "config|rewrite",
        "config|set",
        "slowlog|get",
        "slowlog|help",
        "slowlog|len",
        "slowlog|reset",
    }
    missing = introspection_commands - commands
    if missing:
        raise RuntimeError(f"introspection subcommands missing from ACL categories: {sorted(missing)}")

    user_rules = ("reset", "on", ">acl-diff-secret", "~allowed:*", "+get", "+set", "+multi", "+exec")
    for client in (kvd, redis):
        require_equal("ACL SETUSER", client.call("ACL", "SETUSER", "acl-diff", *user_rules), "OK")
    require_equal("restricted ACL GETUSER", kvd.call("ACL", "GETUSER", "acl-diff"), redis.call("ACL", "GETUSER", "acl-diff"))
    require_equal("restricted ACL LIST", kvd.call("ACL", "LIST"), redis.call("ACL", "LIST"))

    wrongpass = []
    for address in (args.kvd, args.redis):
        unauth = Client(address)
        wrongpass.append(unauth.call("AUTH", "acl-diff", "wrong"))
    require_equal("WRONGPASS", *wrongpass)

    command_denials = []
    key_denials = []
    for address in (args.kvd, args.redis):
        user = Client(address)
        require_equal("AUTH success", user.call("AUTH", "acl-diff", "acl-diff-secret"), "OK")
        command_denials.append(user.call("HGET", "allowed:key", "field"))
        key_denials.append(user.call("GET", "denied:key"))
    require_equal("NOPERM command", *command_denials)
    require_equal("NOPERM key", *key_denials)

    for name, pattern, expected, forbidden in (
        ("acl-read", "%R~acl:*", ("GET", "acl:mode"), ("SET", "acl:mode", "value")),
        ("acl-write", "%W~acl:*", ("SET", "acl:mode", "value"), ("GET", "acl:mode")),
    ):
        replies = []
        denied = []
        for client, address in ((kvd, args.kvd), (redis, args.redis)):
            require_equal(
                f"{name} setup",
                client.call("ACL", "SETUSER", name, "reset", "on", ">mode-secret", pattern, "+get", "+set"),
                "OK",
            )
            user = Client(address)
            require_equal(f"{name} AUTH", user.call("AUTH", name, "mode-secret"), "OK")
            if name == "acl-write":
                user.call("SET", "acl:mode", "value")
            replies.append(user.call(*expected))
            denied.append(user.call(*forbidden))
        require_equal(f"{name} allowed key mode", *replies)
        require_equal(f"{name} forbidden key mode", *denied)

    lmove_denials = []
    lmove_allowed = []
    for name, pattern in (
        ("acl-lmove-read", "%R~acl:*"),
        ("acl-lmove-write", "%W~acl:*"),
        ("acl-lmove-both", "~acl:*"),
    ):
        replies = []
        for client, address in ((kvd, args.kvd), (redis, args.redis)):
            require_equal(
                f"{name} setup",
                client.call("ACL", "SETUSER", name, "reset", "on", ">move-secret", pattern, "+lmove"),
                "OK",
            )
            user = Client(address)
            require_equal(f"{name} AUTH", user.call("AUTH", name, "move-secret"), "OK")
            replies.append(user.call("LMOVE", "acl:source", "acl:destination", "LEFT", "RIGHT"))
        if name == "acl-lmove-both":
            lmove_allowed = replies
        else:
            lmove_denials.extend(replies)
    require_equal("LMOVE read key permission", *lmove_denials[:2])
    require_equal("LMOVE write key permission", *lmove_denials[2:])
    require_equal("LMOVE both key modes", *lmove_allowed)

    set_read_allowed = []
    set_read_denied = []
    set_write_allowed = []
    set_write_denied = []
    for name, pattern, allowed, denied in (
        (
            "acl-set-read",
            "%R~acl:set:*",
            ("SMEMBERS", "acl:set:key"),
            ("SADD", "acl:set:key", "member"),
        ),
        (
            "acl-set-write",
            "%W~acl:set:*",
            ("SADD", "acl:set:key", "member"),
            ("SMEMBERS", "acl:set:key"),
        ),
    ):
        replies = []
        denials = []
        for admin, address in ((kvd, args.kvd), (redis, args.redis)):
            require_equal(
                f"{name} setup",
                admin.call(
                    "ACL",
                    "SETUSER",
                    name,
                    "reset",
                    "on",
                    ">set-secret",
                    pattern,
                    "+@set",
                ),
                "OK",
            )
            user = Client(address)
            require_equal(f"{name} AUTH", user.call("AUTH", name, "set-secret"), "OK")
            replies.append(user.call(*allowed))
            denials.append(user.call(*denied))
        if name == "acl-set-read":
            set_read_allowed = replies
            set_read_denied = denials
        else:
            set_write_allowed = replies
            set_write_denied = denials
    require_equal("Set read key permission", *set_read_allowed)
    require_equal("Set read-only key denial", *set_read_denied)
    require_equal("Set write key permission", *set_write_allowed)
    require_equal("Set write-only key denial", *set_write_denied)

    for admin in (kvd, redis):
        admin.call("SADD", "acl:set:source:one", "member")
        admin.call("SADD", "acl:set:source:two", "member")
        admin.call("SADD", "acl:set:destination", "old")
        admin.call("SADD", "acl:set:write-only:source:one", "member")
        admin.call("SADD", "acl:set:write-only:source:two", "member")
        admin.call("SADD", "acl:set:write-only:destination", "old")
        admin.call("SADD", "acl:set:move:source", "member")

    store_replies = []
    store_denials = []
    move_replies = []
    for admin, address in ((kvd, args.kvd), (redis, args.redis)):
        require_equal(
            "Set store ACL setup",
            admin.call(
                "ACL",
                "SETUSER",
                "acl-set-store",
                "reset",
                "on",
                ">set-secret",
                "%W~acl:set:destination",
                "%R~acl:set:source:*",
                "+@set",
            ),
            "OK",
        )
        require_equal(
            "Set store write-only ACL setup",
            admin.call(
                "ACL",
                "SETUSER",
                "acl-set-store-no-read",
                "reset",
                "on",
                ">set-secret",
                "%W~acl:set:write-only:*",
                "+@set",
            ),
            "OK",
        )
        require_equal(
            "Set move ACL setup",
            admin.call(
                "ACL",
                "SETUSER",
                "acl-set-move",
                "reset",
                "on",
                ">set-secret",
                "%R~acl:set:move:*",
                "%W~acl:set:move:*",
                "+@set",
            ),
            "OK",
        )
        store_user = Client(address)
        denied_user = Client(address)
        move_user = Client(address)
        require_equal("Set store AUTH", store_user.call("AUTH", "acl-set-store", "set-secret"), "OK")
        require_equal(
            "Set store write-only AUTH",
            denied_user.call("AUTH", "acl-set-store-no-read", "set-secret"),
            "OK",
        )
        require_equal("Set move AUTH", move_user.call("AUTH", "acl-set-move", "set-secret"), "OK")
        store_replies.append(
            store_user.call(
                "SINTERSTORE",
                "acl:set:destination",
                "acl:set:source:one",
                "acl:set:source:two",
            )
        )
        store_denials.append(
            denied_user.call(
                "SINTERSTORE",
                "acl:set:write-only:destination",
                "acl:set:write-only:source:one",
                "acl:set:write-only:source:two",
            )
        )
        move_replies.append(
            move_user.call(
                "SMOVE", "acl:set:move:source", "acl:set:move:destination", "member"
            )
        )
    require_equal("Set store source-read/destination-write key specs", *store_replies)
    require_error_contains("Set store needs source read permission", store_denials[0], "NOPERM")
    require_error_contains("Redis Set store needs source read permission", store_denials[1], "NOPERM")
    require_equal("SMOVE read/write key specs", *move_replies)

    coverage_results = {
        "read key allowed": [],
        "read key denied": [],
        "touch read allowed": [],
        "touch read denied": [],
        "object read allowed": [],
        "object read denied": [],
        "zunion read allowed": [],
        "zunion read denied": [],
        "random read allowed": [],
        "random read denied": [],
        "expiry read allowed": [],
        "expiry read denied": [],
        "zintercard read allowed": [],
        "zintercard read denied": [],
        "write key allowed": [],
        "write key denied": [],
        "linsert write allowed": [],
        "linsert write denied": [],
        "zmpop write allowed": [],
        "zmpop write denied": [],
        "blmpop read/write allowed": [],
        "blmpop read/write denied": [],
        "bzmpop read/write allowed": [],
        "bzmpop read/write denied": [],
        "store key specs allowed": [],
        "store destination denied": [],
        "range store key specs allowed": [],
        "range store destination denied": [],
        "sort key specs allowed": [],
        "sort destination denied": [],
        "rename key specs allowed": [],
        "rename key denied": [],
        "renamenx key specs allowed": [],
        "renamenx key denied": [],
    }
    for admin in (kvd, redis):
        for name, rules in (
            (
                "acl-coverage-read",
                (
                    "reset", "on", ">coverage-secret", "-@all", "%R~acl:coverage:read:*",
                    "+lpos", "+zunion", "+hrandfield", "+zrandmember", "+object",
                    "+expiretime", "+pexpiretime", "+touch", "+zintercard",
                ),
            ),
            (
                "acl-coverage-write",
                (
                    "reset", "on", ">coverage-secret", "-@all",
                    "%R~acl:coverage:write:*", "%W~acl:coverage:write:*",
                    "+linsert", "+lmpop", "+blmpop", "+zmpop", "+bzmpop",
                ),
            ),
            (
                "acl-coverage-store",
                (
                    "reset", "on", ">coverage-secret", "-@all",
                    "%W~acl:coverage:dst:*", "%R~acl:coverage:src:*",
                    "+zrangestore", "+zunionstore", "+sort",
                ),
            ),
            (
                "acl-coverage-rename",
                (
                    "reset", "on", ">coverage-secret", "-@all",
                    "%R~acl:coverage:rename:*", "%W~acl:coverage:rename:*",
                    "+rename", "+renamenx",
                ),
            ),
        ):
            require_equal(
                f"{name} setup",
                admin.call("ACL", "SETUSER", name, *rules),
                "OK",
            )
    for admin in (kvd, redis):
        cases = (
            ("read key allowed", "acl-coverage-read", ("LPOS", "acl:coverage:read:list", "x")),
            ("read key denied", "acl-coverage-read", ("LPOS", "acl:coverage:write:list", "x")),
            ("touch read allowed", "acl-coverage-read", ("TOUCH", "acl:coverage:read:key")),
            ("touch read denied", "acl-coverage-read", ("TOUCH", "acl:coverage:write:key")),
            (
                "expiry read allowed",
                "acl-coverage-read",
                ("EXPIRETIME", "acl:coverage:read:key"),
            ),
            (
                "expiry read denied",
                "acl-coverage-read",
                ("PEXPIRETIME", "acl:coverage:write:key"),
            ),
            (
                "object read allowed",
                "acl-coverage-read",
                ("OBJECT", "ENCODING", "acl:coverage:read:key"),
            ),
            (
                "object read denied",
                "acl-coverage-read",
                ("OBJECT", "ENCODING", "acl:coverage:write:key"),
            ),
            (
                "zunion read allowed",
                "acl-coverage-read",
                ("ZUNION", "1", "acl:coverage:read:zset"),
            ),
            (
                "zunion read denied",
                "acl-coverage-read",
                ("ZUNION", "1", "acl:coverage:write:zset"),
            ),
            (
                "zintercard read allowed",
                "acl-coverage-read",
                ("ZINTERCARD", "1", "acl:coverage:read:zset"),
            ),
            (
                "zintercard read denied",
                "acl-coverage-read",
                ("ZINTERCARD", "1", "acl:coverage:write:zset"),
            ),
            (
                "random read allowed",
                "acl-coverage-read",
                ("HRANDFIELD", "acl:coverage:read:hash"),
            ),
            (
                "random read denied",
                "acl-coverage-read",
                ("HRANDFIELD", "acl:coverage:write:hash"),
            ),
            ("write key allowed", "acl-coverage-write", ("LMPOP", "1", "acl:coverage:write:list", "LEFT")),
            ("write key denied", "acl-coverage-write", ("LMPOP", "1", "acl:coverage:read:list", "LEFT")),
            (
                "blmpop read/write allowed",
                "acl-coverage-write",
                ("BLMPOP", "0", "1", "acl:coverage:write:list", "LEFT", "COUNT", "1"),
            ),
            (
                "blmpop read/write denied",
                "acl-coverage-write",
                ("BLMPOP", "0", "1", "acl:coverage:read:list", "LEFT", "COUNT", "1"),
            ),
            (
                "linsert write allowed",
                "acl-coverage-write",
                ("LINSERT", "acl:coverage:write:list", "BEFORE", "pivot", "value"),
            ),
            (
                "linsert write denied",
                "acl-coverage-write",
                ("LINSERT", "acl:coverage:read:list", "BEFORE", "pivot", "value"),
            ),
            (
                "zmpop write allowed",
                "acl-coverage-write",
                ("ZMPOP", "1", "acl:coverage:write:zset", "MIN"),
            ),
            (
                "zmpop write denied",
                "acl-coverage-write",
                ("ZMPOP", "1", "acl:coverage:read:zset", "MIN"),
            ),
            (
                "bzmpop read/write allowed",
                "acl-coverage-write",
                ("BZMPOP", "0", "1", "acl:coverage:write:zset", "MIN", "COUNT", "1"),
            ),
            (
                "bzmpop read/write denied",
                "acl-coverage-write",
                ("BZMPOP", "0", "1", "acl:coverage:read:zset", "MIN", "COUNT", "1"),
            ),
            (
                "store key specs allowed",
                "acl-coverage-store",
                ("ZUNIONSTORE", "acl:coverage:dst:zset", "1", "acl:coverage:src:zset"),
            ),
            (
                "store destination denied",
                "acl-coverage-store",
                ("ZUNIONSTORE", "acl:coverage:outside:zset", "1", "acl:coverage:src:zset"),
            ),
            (
                "range store key specs allowed",
                "acl-coverage-store",
                ("ZRANGESTORE", "acl:coverage:dst:range", "acl:coverage:src:range", "0", "-1"),
            ),
            (
                "range store destination denied",
                "acl-coverage-store",
                ("ZRANGESTORE", "acl:coverage:outside:range", "acl:coverage:src:range", "0", "-1"),
            ),
            (
                "sort key specs allowed",
                "acl-coverage-store",
                ("SORT", "acl:coverage:src:list", "STORE", "acl:coverage:dst:list"),
            ),
            (
                "sort destination denied",
                "acl-coverage-store",
                ("SORT", "acl:coverage:src:list", "STORE", "acl:coverage:outside:list"),
            ),
            (
                "rename key specs allowed",
                "acl-coverage-rename",
                ("RENAME", "acl:coverage:rename:src", "acl:coverage:rename:dst"),
            ),
            (
                "rename key denied",
                "acl-coverage-rename",
                ("RENAME", "acl:coverage:rename:src", "acl:coverage:outside:dst"),
            ),
            (
                "renamenx key specs allowed",
                "acl-coverage-rename",
                ("RENAMENX", "acl:coverage:rename:src", "acl:coverage:rename:dst"),
            ),
            (
                "renamenx key denied",
                "acl-coverage-rename",
                ("RENAMENX", "acl:coverage:rename:src", "acl:coverage:outside:dst"),
            ),
        )
        for label, username, command in cases:
            coverage_results[label].append(
                admin.call("ACL", "DRYRUN", username, *command)
            )
    for label, replies in coverage_results.items():
        require_equal(f"Command coverage ACL {label}", *replies)

    bitmap_permissions = []
    hll_permissions = []
    for name, category, pattern, allowed, denied, target in (
        (
            "acl-bitmap-read",
            "@bitmap",
            "%R~acl:bitmap:*",
            ("GETBIT", "acl:bitmap:key", "0"),
            ("SETBIT", "acl:bitmap:key", "0", "1"),
            bitmap_permissions,
        ),
        (
            "acl-bitmap-write",
            "@bitmap",
            "%W~acl:bitmap:*",
            ("SETBIT", "acl:bitmap:key", "0", "1"),
            ("GETBIT", "acl:bitmap:key", "0"),
            bitmap_permissions,
        ),
        (
            "acl-hll-read",
            "@hyperloglog",
            "%R~acl:hll:*",
            ("PFCOUNT", "acl:hll:key"),
            ("PFADD", "acl:hll:key", "member"),
            hll_permissions,
        ),
        (
            "acl-hll-write",
            "@hyperloglog",
            "%W~acl:hll:*",
            ("PFADD", "acl:hll:key", "member"),
            ("PFCOUNT", "acl:hll:key"),
            hll_permissions,
        ),
    ):
        for admin, address in ((kvd, args.kvd), (redis, args.redis)):
            require_equal(
                f"{name} setup",
                admin.call(
                    "ACL",
                    "SETUSER",
                    name,
                    "reset",
                    "on",
                    ">bitmap-hll-secret",
                    pattern,
                    f"+{category}",
                ),
                "OK",
            )
            user = Client(address)
            require_equal(
                f"{name} AUTH",
                user.call("AUTH", name, "bitmap-hll-secret"),
                "OK",
            )
            target.extend((user.call(*allowed), user.call(*denied)))
    for label, replies in (
        ("Bitmap read/write key permissions", bitmap_permissions),
        ("HyperLogLog read/write key permissions", hll_permissions),
    ):
        require_equal(f"{label} allowed", replies[0], replies[2])
        require_equal(f"{label} denied", replies[1], replies[3])

    live_denials = []
    multi_denials = []
    for admin, address in ((kvd, args.kvd), (redis, args.redis)):
        user = Client(address)
        require_equal("AUTH success", user.call("AUTH", "acl-diff", "acl-diff-secret"), "OK")
        admin.call("ACL", "SETUSER", "acl-diff", "-get")
        live_denials.append(user.call("GET", "allowed:key"))
        require_equal("restore GET", admin.call("ACL", "SETUSER", "acl-diff", "+get"), "OK")
        require_equal("MULTI", user.call("MULTI"), "OK")
        require_equal("queued SET", user.call("SET", "allowed:queued", "value"), "QUEUED")
        admin.call("ACL", "SETUSER", "acl-diff", "-set")
        multi_denials.append(user.call("EXEC"))
    require_equal("live revocation", *live_denials)
    require_error_contains(
        "KVD MULTI EXEC revocation",
        multi_denials[0],
        "NOPERM User acl-diff has no permissions to run the 'set' command",
    )
    require_error_contains(
        "Redis MULTI EXEC revocation",
        multi_denials[1],
        "NOPERM ACLs rules changed between",
    )

    noauth = []
    for client, address in ((kvd, args.kvd), (redis, args.redis)):
        require_equal("default password", client.call("ACL", "SETUSER", "default", ">acl-root-secret"), "OK")
        noauth.append(Client(address).call("PING"))
    require_equal("NOAUTH", *noauth)

    for client in (kvd, redis):
        client.call("ACL", "DELUSER", *test_users)
        client.call("ACL", "SETUSER", "default", "nopass")
    command_count = kvd.commands + redis.commands
    print(
        "ACL differential: PASS "
        f"(commands={len(commands)} categories={category_count} "
        f"permission_cases=56 tcp_commands={command_count})"
    )


if __name__ == "__main__":
    main()
