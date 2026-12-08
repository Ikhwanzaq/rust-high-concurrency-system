#!/usr/bin/env python3
"""Compare KVD server introspection replies with Redis 7.4."""

import argparse
import socket


class RespError(str):
    pass


NO_REPLY = object()


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=5)
        self.socket.settimeout(5)
        self.buffer = bytearray()

    def close(self):
        self.socket.close()

    def line(self):
        while b"\r\n" not in self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        value, _, rest = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(rest)
        return bytes(value)

    def exact(self, count):
        while len(self.buffer) < count:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        value = bytes(self.buffer[:count])
        del self.buffer[:count]
        return value

    def read(self):
        while not self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed the connection")
            self.buffer.extend(chunk)
        prefix = bytes(self.buffer[:1])
        del self.buffer[:1]
        if prefix in (b"+", b"-", b":", b",", b"#"):
            value = self.line().decode(errors="replace")
            if prefix == b"-":
                return RespError(value)
            if prefix == b":":
                return int(value)
            if prefix == b",":
                return float(value)
            if prefix == b"#":
                return value == "t"
            return value
        if prefix in (b"$", b"!", b"="):
            length = int(self.line())
            if length == -1:
                return None
            value = self.exact(length + 2)[:-2]
            decoded = value.decode(errors="replace")
            return RespError(decoded) if prefix == b"!" else decoded
        if prefix in (b"*", b"~", b">"):
            length = int(self.line())
            if length == -1:
                return None
            return [self.read() for _ in range(length)]
        if prefix == b"_":
            self.line()
            return None
        if prefix == b"%":
            length = int(self.line())
            return [(self.read(), self.read()) for _ in range(length)]
        if prefix == b"|":
            length = int(self.line())
            attributes = [(self.read(), self.read()) for _ in range(length)]
            return ("attributes", attributes, self.read())
        raise RuntimeError(f"unexpected RESP prefix {prefix!r}")

    def call(self, *args):
        self.send(*args)
        return self.read()

    def send(self, *args):
        parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
        request = bytearray(f"*{len(parts)}\r\n".encode())
        for part in parts:
            request.extend(f"${len(part)}\r\n".encode())
            request.extend(part)
            request.extend(b"\r\n")
        self.socket.sendall(request)

    def read_with_timeout(self, timeout):
        original_timeout = self.socket.gettimeout()
        self.socket.settimeout(timeout)
        try:
            return self.read()
        except socket.timeout:
            return NO_REPLY
        finally:
            self.socket.settimeout(original_timeout)


CLIENT_FIELDS = (
    "id addr laddr fd name age idle flags db sub psub ssub multi watch qbuf "
    "qbuf-free argv-mem multi-mem rbs rbp obl oll omem tot-mem events cmd user "
    "redir resp lib-name lib-ver"
).split()

REQUIRED_INFO = {
    "server": {
        "redis_version",
        "kvd_version",
        "redis_mode",
        "os",
        "arch_bits",
        "process_id",
        "run_id",
        "tcp_port",
        "uptime_in_seconds",
        "uptime_in_days",
        "executable",
        "config_file",
    },
    "clients": {
        "connected_clients",
        "blocked_clients",
        "maxclients",
        "pubsub_clients",
        "watching_clients",
        "clients_in_timeout_table",
        "total_watched_keys",
        "total_blocking_keys",
    },
    "memory": {
        "used_memory",
        "used_memory_human",
        "maxmemory",
        "maxmemory_human",
        "maxmemory_policy",
        "used_memory_peak",
    },
    "persistence": {
        "loading",
        "aof_enabled",
        "aof_rewrite_in_progress",
        "rdb_bgsave_in_progress",
        "rdb_last_save_time",
    },
    "stats": {
        "total_connections_received",
        "total_commands_processed",
        "instantaneous_ops_per_sec",
        "rejected_connections",
        "expired_keys",
        "evicted_keys",
        "keyspace_hits",
        "keyspace_misses",
        "pubsub_channels",
        "pubsub_patterns",
        "total_net_input_bytes",
        "total_net_output_bytes",
    },
    "cpu": {"used_cpu_sys", "used_cpu_user"},
    "cluster": {"cluster_enabled"},
}


def normalized(value):
    if isinstance(value, RespError):
        return ("error", str(value))
    if isinstance(value, list):
        return [normalized(item) for item in value]
    if isinstance(value, tuple):
        return tuple(normalized(item) for item in value)
    return value


def require_equal(label, left, right):
    if normalized(left) != normalized(right):
        raise RuntimeError(
            f"{label} differs: KVD={normalized(left)!r} Redis={normalized(right)!r}"
        )


def fields(client, command):
    output = client.call(*command)
    if isinstance(output, RespError):
        raise RuntimeError(f"{command!r} failed: {output}")
    if output.startswith("txt:"):
        output = output[4:]
    return [item.split("=", 1)[0] for item in output.split() if "=" in item]


def info_sections(client, *args):
    output = client.call("INFO", *args)
    if isinstance(output, RespError):
        raise RuntimeError(f"INFO {args!r} failed: {output}")
    if output.startswith("txt:"):
        output = output[4:]
    sections = {}
    section = None
    for line in output.splitlines():
        if line.startswith("# "):
            section = line[2:].strip().lower()
            sections[section] = []
        elif section and ":" in line:
            sections[section].append(line.split(":", 1)[0])
    return sections


def config_pairs(reply):
    if isinstance(reply, RespError):
        raise RuntimeError(f"CONFIG GET failed: {reply}")
    if reply and isinstance(reply[0], tuple):
        return {key: value for key, value in reply}
    if len(reply) % 2:
        raise RuntimeError(f"CONFIG GET returned an odd number of array elements: {reply!r}")
    return dict(zip(reply[::2], reply[1::2]))


def exec_pause_case(address, protocol):
    admin = Client(address)
    writer = Client(address)
    reader = Client(address)
    clients = (admin, writer, reader)
    try:
        if protocol == 3:
            for client in clients:
                hello = client.call("HELLO", "3")
                if isinstance(hello, RespError):
                    raise RuntimeError(f"HELLO 3 failed during pause probe: {hello}")

        key = f"intro-pause-exec-{protocol}"
        multi = writer.call("MULTI")
        queued = writer.call("SET", key, "value")
        paused = admin.call("CLIENT", "PAUSE", "4000", "WRITE")
        writer.send("EXEC")
        early = writer.read_with_timeout(0.3)
        if early is not NO_REPLY:
            raise RuntimeError(
                f"RESP{protocol} EXEC with a queued SET was not delayed: {early!r}"
            )

        during_pause = reader.call("GET", key)
        unpaused = admin.call("CLIENT", "UNPAUSE")
        executed = writer.read()
        after_unpause = reader.call("GET", key)
        result = (
            multi,
            queued,
            paused,
            "NO_REPLY",
            during_pause,
            unpaused,
            executed,
            after_unpause,
        )
        expected = ("OK", "QUEUED", "OK", "NO_REPLY", None, "OK", ["OK"], "value")
        if result != expected:
            raise RuntimeError(
                f"RESP{protocol} queued EXEC pause result differs: "
                f"observed={result!r} expected={expected!r}"
            )
        return result
    finally:
        try:
            admin.call("CLIENT", "UNPAUSE")
        except (OSError, RuntimeError):
            pass
        for client in clients:
            client.close()


def check_protocol(kvd, redis, protocol, kvd_address, redis_address):
    if protocol == 3:
        for client, label in ((kvd, "KVD"), (redis, "Redis")):
            hello = client.call("HELLO", "3")
            if isinstance(hello, RespError):
                raise RuntimeError(f"{label} HELLO 3 failed: {hello}")
    require_equal(
        f"RESP{protocol} CLIENT PAUSE WRITE delayed EXEC shape",
        exec_pause_case(kvd_address, protocol),
        exec_pause_case(redis_address, protocol),
    )
    no_touch = kvd.call("CLIENT", "NO-TOUCH", "ON")
    if no_touch != RespError("ERR unknown subcommand 'NO-TOUCH'. Try CLIENT HELP."):
        raise RuntimeError(f"RESP{protocol} NO-TOUCH fallback differs: {no_touch!r}")
    require_equal(
        f"RESP{protocol} CONFIG RESETSTAT",
        kvd.call("CONFIG", "RESETSTAT"),
        redis.call("CONFIG", "RESETSTAT"),
    )
    require_equal(f"RESP{protocol} CLIENT SETNAME", kvd.call("CLIENT", "SETNAME", "intro-diff"), redis.call("CLIENT", "SETNAME", "intro-diff"))
    require_equal(f"RESP{protocol} CLIENT SETINFO name", kvd.call("CLIENT", "SETINFO", "LIB-NAME", "intro-diff"), redis.call("CLIENT", "SETINFO", "LIB-NAME", "intro-diff"))
    require_equal(f"RESP{protocol} CLIENT SETINFO version", kvd.call("CLIENT", "SETINFO", "LIB-VER", "1"), redis.call("CLIENT", "SETINFO", "LIB-VER", "1"))
    require_equal(f"RESP{protocol} invalid SETINFO", kvd.call("CLIENT", "SETINFO", "BOGUS", "x"), redis.call("CLIENT", "SETINFO", "BOGUS", "x"))
    require_equal(f"RESP{protocol} invalid SETINFO name", kvd.call("CLIENT", "SETINFO", "LIB-NAME", "bad name"), redis.call("CLIENT", "SETINFO", "LIB-NAME", "bad name"))
    for label, command in (
        ("unknown CLIENT LIST type", ("CLIENT", "LIST", "TYPE", "invalid")),
        ("incomplete CLIENT KILL", ("CLIENT", "KILL", "ID")),
        ("invalid CLIENT UNBLOCK id", ("CLIENT", "UNBLOCK", "-1")),
        ("invalid CLIENT PAUSE mode", ("CLIENT", "PAUSE", "1", "invalid")),
        ("invalid CLIENT REPLY mode", ("CLIENT", "REPLY", "invalid")),
        ("negative SLOWLOG GET count", ("SLOWLOG", "GET", "-2")),
    ):
        require_equal(f"RESP{protocol} {label}", kvd.call(*command), redis.call(*command))
    redis_client_help = redis.call("CLIENT", "HELP")
    kvd_client_help = kvd.call("CLIENT", "HELP")
    if isinstance(redis_client_help, RespError) or isinstance(kvd_client_help, RespError):
        raise RuntimeError(
            f"CLIENT HELP failed: KVD={kvd_client_help!r} Redis={redis_client_help!r}"
        )
    redis_client_help = [
        line
        for line in redis_client_help
        if not line.startswith("NO-TOUCH")
        and line != "    Will not touch LRU/LFU stats when this mode is on."
    ]
    require_equal(
        f"RESP{protocol} CLIENT HELP (excluding unsupported NO-TOUCH)",
        kvd_client_help,
        redis_client_help,
    )
    require_equal(
        f"RESP{protocol} SLOWLOG HELP",
        kvd.call("SLOWLOG", "HELP"),
        redis.call("SLOWLOG", "HELP"),
    )
    require_equal(f"RESP{protocol} CONFIG REWRITE", kvd.call("CONFIG", "REWRITE"), redis.call("CONFIG", "REWRITE"))
    require_equal(f"RESP{protocol} CONFIG unknown option", kvd.call("CONFIG", "SET", "intro-unknown", "x"), redis.call("CONFIG", "SET", "intro-unknown", "x"))
    require_equal(f"RESP{protocol} SLOWLOG RESET", kvd.call("SLOWLOG", "RESET"), redis.call("SLOWLOG", "RESET"))
    config_baselines = []
    config_errors = []
    for client, label in ((kvd, "KVD"), (redis, "Redis")):
        options = config_pairs(client.call("CONFIG", "GET", "save", "maxmemory", "save"))
        if set(options) != {"save", "maxmemory"}:
            raise RuntimeError(f"{label} CONFIG GET pattern/dedup behavior differs: {options!r}")
        before = config_pairs(client.call("CONFIG", "GET", "maxmemory", "maxmemory-policy"))
        config_baselines.append(before)
        config_errors.append(client.call(
            "CONFIG",
            "SET",
            "maxmemory",
            "12345",
            "maxmemory-policy",
            "not-a-policy",
        ))
    if not all(isinstance(error, RespError) for error in config_errors):
        raise RuntimeError(f"invalid atomic CONFIG SET was accepted: {config_errors!r}")
    require_equal(f"RESP{protocol} invalid atomic CONFIG SET", *config_errors)
    for (client, label), before in zip(((kvd, "KVD"), (redis, "Redis")), config_baselines):
        after = config_pairs(client.call("CONFIG", "GET", "maxmemory", "maxmemory-policy"))
        if after != before:
            raise RuntimeError(f"{label} partially applied invalid CONFIG SET: before={before!r} after={after!r}")

    kvd_fields = fields(kvd, ("CLIENT", "INFO"))
    redis_fields = fields(redis, ("CLIENT", "INFO"))
    if kvd_fields != CLIENT_FIELDS or redis_fields != CLIENT_FIELDS:
        raise RuntimeError(
            f"RESP{protocol} CLIENT INFO field order differs: "
            f"KVD={kvd_fields!r} Redis={redis_fields!r}"
        )
    for client, label in ((kvd, "KVD"), (redis, "Redis")):
        listing = client.call("CLIENT", "LIST")
        if isinstance(listing, RespError):
            raise RuntimeError(f"{label} CLIENT LIST failed: {listing}")
        if listing.startswith("txt:"):
            listing = listing[4:]
        lines = [line for line in listing.splitlines() if line]
        if not lines:
            raise RuntimeError(f"{label} CLIENT LIST returned no clients")
        list_fields = [item.split("=", 1)[0] for item in lines[-1].split()]
        if list_fields != CLIENT_FIELDS:
            raise RuntimeError(f"{label} CLIENT LIST field order differs: {list_fields!r}")

    kvd_default = info_sections(kvd, "default")
    redis_default = info_sections(redis, "default")
    if list(kvd_default) != list(redis_default):
        raise RuntimeError(
            f"INFO default section order differs: "
            f"KVD={list(kvd_default)!r} Redis={list(redis_default)!r}"
        )
    kvd_info = info_sections(kvd, "all")
    redis_info = info_sections(redis, "all")
    if list(kvd_info) != list(redis_info):
        raise RuntimeError(
            f"INFO all section order differs: "
            f"KVD={list(kvd_info)!r} Redis={list(redis_info)!r}"
        )
    selected_kvd = info_sections(kvd, "SERVER", "CPU")
    selected_redis = info_sections(redis, "SERVER", "CPU")
    if set(selected_kvd) != {"server", "cpu"} or set(selected_redis) != {"server", "cpu"}:
        raise RuntimeError(
            f"INFO section filtering differs: KVD={sorted(selected_kvd)} "
            f"Redis={sorted(selected_redis)}"
        )
    missing_required = {
        section: sorted(required - set(kvd_info.get(section, [])))
        for section, required in REQUIRED_INFO.items()
        if required - set(kvd_info.get(section, []))
    }
    if missing_required:
        raise RuntimeError(f"INFO required fields missing: {missing_required!r}")
    missing = {}
    for section, redis_fields in redis_info.items():
        kvd_names = kvd_info.get(section, [])
        missing_fields = [name for name in redis_fields if name not in kvd_names]
        if missing_fields:
            missing[section] = missing_fields
        expected_order = [name for name in redis_fields if name in kvd_names]
        if section == "commandstats":
            if set(kvd_names) != set(redis_fields):
                raise RuntimeError(
                    f"RESP{protocol} INFO commandstats field set differs: "
                    f"KVD-only={sorted(set(kvd_names) - set(redis_fields))} "
                    f"Redis-only={sorted(set(redis_fields) - set(kvd_names))}"
                )
        elif kvd_names != expected_order and section in redis_info:
            # KVD-specific fields are allowed, but common Redis fields retain Redis order.
            common = [name for name in kvd_names if name in redis_fields]
            if common != expected_order:
                raise RuntimeError(
                    f"RESP{protocol} INFO {section} field order differs: "
                    f"KVD={common!r} Redis={expected_order!r}"
                )
    unknown = kvd.call("INFO", "not-a-real-section")
    if unknown != "":
        raise RuntimeError(f"INFO unknown-section reply is not empty: {unknown!r}")
    print(f"RESP{protocol} INFO fields omitted by KVD: {missing}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    args = parser.parse_args()
    for protocol in (2, 3):
        kvd = Client(args.kvd)
        redis = Client(args.redis)
        try:
            check_protocol(kvd, redis, protocol, args.kvd, args.redis)
        finally:
            kvd.close()
            redis.close()
    print("introspection differential: PASS (RESP2, RESP3)")


if __name__ == "__main__":
    main()
