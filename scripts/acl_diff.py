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
    )
    for client in (kvd, redis):
        client.call("ACL", "DELUSER", *test_users)

    require_equal("default ACL GETUSER", kvd.call("ACL", "GETUSER", "default"), redis.call("ACL", "GETUSER", "default"))
    require_equal("default ACL LIST", kvd.call("ACL", "LIST"), redis.call("ACL", "LIST"))
    commands = set(kvd.call("ACL", "CAT", "all"))
    categories = kvd.call("ACL", "CAT")
    category_count = 0
    for category in categories:
        kvd_commands = set(kvd.call("ACL", "CAT", category))
        redis_commands = set(redis.call("ACL", "CAT", category)) & commands
        if kvd_commands != redis_commands:
            raise RuntimeError(
                f"category @{category} differs: "
                f"KVD-only={sorted(kvd_commands - redis_commands)} "
                f"Redis-only={sorted(redis_commands - kvd_commands)}"
            )
        category_count += 1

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
        client.call("ACL", "SETUSER", "default", "resetpass")
    command_count = kvd.commands + redis.commands
    print(
        "ACL differential: PASS "
        f"(commands={len(commands)} categories={category_count} "
        f"permission_cases=11 tcp_commands={command_count})"
    )


if __name__ == "__main__":
    main()
