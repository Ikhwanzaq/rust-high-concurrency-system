#!/usr/bin/env python3
import argparse
import json
import socket


def encode(args):
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=10)
        self.sock.settimeout(10)
        self.reader = self.sock.makefile("rb")

    def read_reply(self):
        prefix = self.reader.read(1)
        line = self.reader.readline()
        if not prefix or not line.endswith(b"\r\n"):
            raise RuntimeError("invalid RESP response")
        value = line[:-2]
        raw = prefix + line
        if prefix == b"+":
            return "simple", value, raw
        if prefix == b"-":
            return "error", value, raw
        if prefix == b":":
            return "integer", int(value), raw
        if prefix == b"$":
            length = int(value)
            if length < 0:
                return "bulk", None, raw
            payload = self.reader.read(length + 2)
            if len(payload) != length + 2 or not payload.endswith(b"\r\n"):
                raise RuntimeError("invalid RESP bulk")
            return "bulk", payload[:-2], raw + payload
        if prefix == b"*":
            length = int(value)
            if length < 0:
                return "array", None, raw
            replies = [self.read_reply() for _ in range(length)]
            return "array", [reply[1] for reply in replies], raw + b"".join(
                reply[2] for reply in replies
            )
        raise RuntimeError(f"unexpected RESP type {prefix!r}")

    def read(self):
        kind, value, _ = self.read_reply()
        if kind == "error":
            raise RuntimeError(value.decode())
        return value

    def command(self, *args):
        self.sock.sendall(encode(args))
        return self.read()

    def command_raw(self, *args):
        self.sock.sendall(encode(args))
        return self.read_reply()

    def pipeline(self, commands):
        self.sock.sendall(b"".join(encode(command) for command in commands))
        return [self.read() for _ in commands]

    def pipeline_raw(self, commands):
        self.sock.sendall(b"".join(encode(command) for command in commands))
        return [self.read_reply() for _ in commands]

    def close(self):
        self.reader.close()
        self.sock.close()


def key_slot(key):
    start = key.find(b"{")
    if start >= 0:
        end = key.find(b"}", start + 1)
        if end > start + 1:
            key = key[start + 1 : end]
    crc = 0
    for byte in key:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc & 0x3FFF


def parse_nodes(nodes_text):
    owners = {}
    nodes = {}
    lines = nodes_text.splitlines()
    for line in lines:
        fields = line.split()
        node_id = fields[0]
        address = fields[1].split("@", 1)[0]
        details = {
            "node_id": node_id,
            "flags": fields[2],
            "epoch": fields[6],
            "migration_states": [],
        }
        for value in fields[8:]:
            if value.startswith("["):
                details["migration_states"].append(value)
                continue
            if "-" in value:
                start, end = map(int, value.split("-", 1))
            else:
                start = end = int(value)
            for slot in range(start, end + 1):
                owners[slot] = node_id
        nodes[address] = details
    return owners, nodes


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--a", required=True)
    parser.add_argument("--b", required=True)
    parser.add_argument("--c", required=True)
    parser.add_argument("--counter-prefix", default="cluster-counter")
    parser.add_argument("--counter-count", type=int, default=10_000)
    parser.add_argument("--list", required=True)
    args = parser.parse_args()
    nodes = {args.a: Client(args.a), args.b: Client(args.b), args.c: Client(args.c)}
    try:
        node_ids = {
            address: client.command("CLUSTER", "MYID").decode()
            for address, client in nodes.items()
        }
        address_by_id = {node_id: address for address, node_id in node_ids.items()}
        owner = node_ids[args.b]
        nodes_text_by_address = {
            address: client.command("CLUSTER", "NODES").decode()
            for address, client in nodes.items()
        }
        parsed_maps = {
            address: parse_nodes(nodes_text)
            for address, nodes_text in nodes_text_by_address.items()
        }
        reference_owners, _ = parsed_maps[args.a]
        for address, client in nodes.items():
            if parsed_maps[address][0] != reference_owners:
                raise SystemExit(f"node map mismatch in {address}")
        if any(reference_owners.get(slot) != node_ids[args.c] for slot in range(2048)):
            raise SystemExit("slots 0-2047 are not owned by node C")
        if any(reference_owners.get(slot) != owner for slot in range(2048, 4096)):
            raise SystemExit("slots 2048-4095 are not owned by node B")

        expected = {}
        slots = set()
        seeded = 0
        tag_index = 0
        while seeded < 2000:
            tag = f"reshard-{tag_index}".encode()
            tag_index += 1
            slot = key_slot(b"{" + tag + b"}")
            if slot < 2048:
                key = f"cluster-seed-{seeded}".encode() + b"{" + tag + b"}"
                expected.setdefault(slot, set()).add(key)
                slots.add(slot)
                seeded += 1
        for index in range(100_000):
            tag = f"stream-reshard-{index}".encode()
            stream_key = b"cluster-stream{" + tag + b"}"
            stream_slot = key_slot(stream_key)
            if stream_slot < 2048:
                expected.setdefault(stream_slot, set()).add(stream_key)
                slots.add(stream_slot)
                break
        else:
            raise SystemExit("could not find grouped stream in the migrated slots")
        counter_keys = []
        for index in range(args.counter_count):
            key = f"{args.counter_prefix}-{index}{{counter-{index}}}".encode()
            expected.setdefault(key_slot(key), set()).add(key)
            slots.add(key_slot(key))
            counter_keys.append(key)
        list_key = args.list.encode()
        if key_slot(list_key) >= 2048:
            raise SystemExit("list key is outside the migrated slots")
        slots.add(key_slot(list_key))

        ordered_slots = sorted(slots)
        actual = {}
        for address, client in nodes.items():
            replies = client.pipeline(
                [
                    ("CLUSTER", "GETKEYSINSLOT", slot, 10000)
                    for slot in ordered_slots
                ]
            )
            if any(not isinstance(keys, list) for keys in replies):
                raise RuntimeError("GETKEYSINSLOT returned an invalid response")
            actual[address] = {
                slot: set(keys) for slot, keys in zip(ordered_slots, replies)
            }

        list_owner = address_by_id[reference_owners[key_slot(list_key)]]
        if list_key in actual[list_owner].get(key_slot(list_key), set()):
            expected.setdefault(key_slot(list_key), set()).add(list_key)
        for slot in ordered_slots:
            expected_keys = expected.get(slot, set())
            owner_address = address_by_id[reference_owners[slot]]
            for address in nodes:
                actual_keys = actual[address].get(slot, set())
                if address == owner_address:
                    if actual_keys != expected_keys:
                        raise SystemExit(
                            f"key placement mismatch in slot {slot}: "
                            f"expected={len(expected_keys)} actual={len(actual_keys)}"
                        )
                elif actual_keys:
                    raise SystemExit(f"keys remain on non-owner in slot {slot}")

        mismatches = []
        for address, client in nodes.items():
            owned_counters = [
                key for key in counter_keys
                if reference_owners[key_slot(key)]
                == node_ids[address]
            ]
            replies = client.pipeline_raw([("GET", key) for key in owned_counters])
            mismatches.extend(
                (address, key, reply)
                for key, reply in zip(owned_counters, replies)
                if reply[0] == "error" or reply[1] != b"1"
            )

        if mismatches:
            wrong_keys = [key for _, key, _ in mismatches]
            wrong_slots = sorted({key_slot(key) for key in wrong_keys})
            fresh_actual = {}
            for address, client in nodes.items():
                replies = client.pipeline(
                    [
                        ("CLUSTER", "GETKEYSINSLOT", slot, 10000)
                        for slot in wrong_slots
                    ]
                )
                fresh_actual[address] = {
                    slot: set(keys) for slot, keys in zip(wrong_slots, replies)
                }
            sequential_replies = []
            for address, key, _ in mismatches[:8]:
                reply = nodes[address].command_raw("GET", key)
                sequential_replies.append(reply)
                kind, value, raw = reply
                print(
                    "cluster_key_sequential_diagnostic "
                    + json.dumps(
                        {
                            "key": key.decode(errors="backslashreplace"),
                            "owner": address,
                            "kind": kind,
                            "value": value.decode(errors="backslashreplace")
                            if isinstance(value, bytes)
                            else value,
                            "raw_resp": raw.decode(errors="backslashreplace"),
                        },
                        sort_keys=True,
                    )
                )
            slot_replies = nodes[args.a].pipeline_raw(
                [("CLUSTER", "KEYSLOT", key) for key in wrong_keys]
            )
            exists_replies = {
                address: client.pipeline_raw(
                    [("EXISTS", key) for key in wrong_keys]
                )
                for address, client in nodes.items()
            }
            for (address, key, owner_reply), slot_reply in zip(
                mismatches, slot_replies
            ):
                slot = key_slot(key)
                diagnostic = {
                    "key": key.decode(errors="backslashreplace"),
                    "python_slot": slot,
                    "cluster_keyslot_raw": slot_reply[2].decode(
                        errors="backslashreplace"
                    ),
                    "owner_raw_resp": owner_reply[2].decode(
                        errors="backslashreplace"
                    ),
                    "nodes": {},
                }
                for node_address, client in nodes.items():
                    getkeys = fresh_actual[node_address].get(slot, set())
                    exists_reply = exists_replies[node_address][
                        wrong_keys.index(key)
                    ]
                    node_details = parsed_maps[node_address][1]
                    node_details = node_details.get(node_address, {})
                    diagnostic["nodes"][node_address] = {
                        **node_details,
                        "slot_owner": parsed_maps[node_address][0].get(slot),
                        "migration_states_for_slot": [
                            state
                            for state in node_details.get("migration_states", [])
                            if state.startswith(f"[{slot}->")
                            or state.startswith(f"[{slot}-<")
                        ],
                        "exists_raw_resp": exists_reply[2].decode(
                            errors="backslashreplace"
                        ),
                        "getkeysinslot_lists_key": key in getkeys,
                    }
                print(
                    "cluster_key_diagnostic "
                    + json.dumps(diagnostic, sort_keys=True)
                )
            error_replies = [
                reply
                for reply in slot_replies
                + [reply for replies in exists_replies.values() for reply in replies]
                + [reply for _, _, reply in mismatches]
                + sequential_replies
                if reply[0] == "error"
            ]
            errors = [
                reply[1].decode(errors="backslashreplace")
                for reply in error_replies
            ]
            if errors:
                raise SystemExit(f"RESP error during placement diagnostics: {errors[0]}")
            address, key, reply = mismatches[0]
            raise SystemExit(
                f"counter value mismatch on slot owner {address}: "
                f"{key!r} raw={reply[2]!r} "
                f"({len(mismatches)} mismatches)"
            )
        print(
            f"cluster_placement slots=4096 seed_keys=2000 "
            f"counter_keys={args.counter_count} exact_owner=PASS"
        )
    finally:
        for client in nodes.values():
            client.close()


if __name__ == "__main__":
    main()
