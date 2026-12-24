"""Private rooms/channels: scoped group messaging for live task sessions."""

import asyncio
import json
import os
import sqlite3
import uuid
from pathlib import Path

import pytest

from agentmailbus.adapters import claude_frames, deliver_dsh, deliver_wake, opencode_frame
from agentmailbus.broker import Broker
from agentmailbus.cli import main as cli_main
from agentmailbus.mcp import handle_request
from agentmailbus.net import parse_allow
from agentmailbus.omi import OmiMirror
from agentmailbus.protocol import MAX_ROOMS_PER_AGENT, ProtocolError, check_room_key, copy_id
from agentmailbus.registry import save_binding
from agentmailbus.relay import Relay
from agentmailbus.store import BrokerStore, SeenStore


class Recording:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    def deliver(self, binding, message) -> bool:
        self.messages.append(message)
        return True


async def _relay(tmp_path: Path, host: str, agent: str, port: int, rec: Recording):
    base = tmp_path / host
    save_binding(
        base / "sessions",
        {"name": agent, "harness": "grok", "pid": os.getpid(), "wake": str(base / f"{agent}.wake"), "socket": ""},
    )
    relay = Relay(
        url=f"ws://127.0.0.1:{port}",
        token="test-token",
        host_id=host,
        socket_path=base / "relay.sock",
        registry=base / "sessions",
        seen=SeenStore(base / "seen.db"),
        adapters={h: rec.deliver for h in ("grok", "orca", "claude", "dsh")},
    )
    relay.backoff_start = 0.05
    task = asyncio.create_task(relay.run())
    await asyncio.wait_for(relay.connected.wait(), 5)
    await _until(lambda: agent in relay.registered)
    return relay, task


async def _stop(relay, task) -> None:
    await relay.close()
    await task


async def _until(pred) -> None:
    for _ in range(100):
        if pred():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("timed out")


def test_open_room_fanout_and_idempotency(tmp_path: Path) -> None:
    asyncio.run(_open_room(tmp_path))


async def _open_room(tmp_path: Path) -> None:
    store = BrokerStore(tmp_path / "broker.db")
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b, rec_c = Recording(), Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)
        c = await _relay(tmp_path, "host-c", "gamma", broker.port, rec_c)

        j1 = await a[0].local_join_room("alpha", "task.auth_1")
        assert j1 == {"ok": True, "room": "task.auth_1", "locked": False, "members": ["alpha"]}
        j2 = await b[0].local_join_room("beta", "task.auth_1")
        assert j2 == {"ok": True, "room": "task.auth_1", "locked": False, "members": ["alpha", "beta"]}

        # Non-member cannot send to the room.
        denied = await c[0].local_room_send("gamma", "task.auth_1", "intrude")
        assert denied == {"ok": False, "id": denied["id"], "error": "not-in-room"}

        # Member send reaches online room members (except sender), not gamma.
        sent = await a[0].local_room_send("alpha", "task.auth_1", "pr ready")
        assert sent["ok"] is True
        assert sent["room"] == "task.auth_1"
        assert sent["recipients"] == ["beta"]
        await _until(lambda: len(rec_b.messages) == 1)
        got = rec_b.messages[0]
        assert got["text"] == "pr ready"
        assert got["from"] == "alpha"
        assert got["to"] == "beta"
        assert got["room"] == "task.auth_1"
        assert "broadcast" not in got
        salt = store.get_broadcast(sent["id"])["salt"]
        assert got["id"] == copy_id(salt, "beta")
        assert rec_a.messages == []
        assert rec_c.messages == []

        # Retry with same id does not redeliver and preserves original text.
        retry = await a[0].local_room_send("alpha", "task.auth_1", "changed", mid=sent["id"])
        assert retry["ok"] is True
        assert retry["recipients"] == ["beta"]
        await asyncio.sleep(0.25)
        assert len(rec_b.messages) == 1
        assert {
            r["text"] for r in store.conn.execute("SELECT text FROM messages WHERE broadcast=?", (sent["id"],))
        } == {"pr ready"}

        # Receipts reflect room kind and isolate visibility per relay.
        st_sender = await a[0].local_status(sent["id"])
        assert st_sender["ok"] is True
        assert st_sender["kind"] == "room"
        assert st_sender["room"] == "task.auth_1"
        assert [r["name"] for r in st_sender["recipients"]] == ["beta"]

        st_other = await c[0].local_status(sent["id"])
        assert st_other == {"ok": False, "id": sent["id"], "error": "unknown-message"}

        await _stop(*a)
        await _stop(*b)
        await _stop(*c)
    finally:
        await broker.stop()


def test_locked_rooms_hide_and_hash_keys(tmp_path: Path) -> None:
    asyncio.run(_locked_rooms(tmp_path))


async def _locked_rooms(tmp_path: Path) -> None:
    db_path = tmp_path / "broker.db"
    store = BrokerStore(db_path)
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b, rec_c = Recording(), Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)
        c = await _relay(tmp_path, "host-c", "gamma", broker.port, rec_c)

        # Open room cannot be hijacked with a key.
        assert (await a[0].local_join_room("alpha", "open-chan"))["ok"] is True
        conflict = await b[0].local_join_room("beta", "open-chan", key="secret")
        assert conflict == {"ok": False, "error": "room-key-conflict"}

        # Locked room stores hashed key, rejects wrong/missing keys, and hides from non-members.
        secret = "super-secret-room-key"
        created = await a[0].local_join_room("alpha", "vault-room", key=secret)
        assert created == {"ok": True, "room": "vault-room", "locked": True, "members": ["alpha"]}
        row = store.conn.execute("SELECT key_salt, key_hash FROM rooms WHERE name='vault-room'").fetchone()
        assert row is not None and len(row["key_salt"]) == 32 and len(row["key_hash"]) == 64
        int(row["key_hash"], 16)
        assert secret not in row["key_hash"]

        missing = await b[0].local_join_room("beta", "vault-room")
        assert missing == {"ok": False, "error": "bad-room-key"}
        wrong = await b[0].local_join_room("beta", "vault-room", key="wrong")
        assert wrong == {"ok": False, "error": "bad-room-key"}
        ok = await b[0].local_join_room("beta", "vault-room", key=secret)
        assert ok == {"ok": True, "room": "vault-room", "locked": True, "members": ["alpha", "beta"]}

        # Non-member sees only open-chan; member sees both; unauthenticated query sees only open-chan.
        c_rooms = await c[0].local_list_rooms("gamma")
        assert c_rooms == {
            "ok": True,
            "rooms": [{"name": "open-chan", "locked": False, "joined": False, "members": ["alpha"]}],
        }
        anon_rooms = await c[0].local_list_rooms()
        assert anon_rooms == c_rooms
        b_rooms = await b[0].local_list_rooms("beta")
        assert b_rooms == {
            "ok": True,
            "rooms": [
                {"name": "open-chan", "locked": False, "joined": False, "members": ["alpha"]},
                {"name": "vault-room", "locked": True, "joined": True, "members": ["alpha", "beta"]},
            ],
        }

        # Non-member room_send reveals nothing about locked room existence.
        no_send = await c[0].local_room_send("gamma", "vault-room", "hi")
        ghost_send = await c[0].local_room_send("gamma", "nonexistent-room", "hi")
        assert no_send["error"] == "not-in-room"
        assert ghost_send["error"] == "not-in-room"

        await _stop(*a)
        await _stop(*b)
        await _stop(*c)
    finally:
        await broker.stop()


def test_membership_cleanup_and_id_conflicts(tmp_path: Path) -> None:
    asyncio.run(_cleanup(tmp_path))


async def _cleanup(tmp_path: Path) -> None:
    db_path = tmp_path / "broker.db"
    store = BrokerStore(db_path)
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b = Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)

        await a[0].local_join_room("alpha", "ephem", key="k1")
        await b[0].local_join_room("beta", "ephem", key="k1")

        # Explicit leave removes beta; room remains until alpha also leaves or disconnects.
        left = await b[0].local_leave_room("beta", "ephem")
        assert left == {"ok": True, "room": "ephem", "was_member": True}
        assert store.room_members("ephem") == ["alpha"]
        left_again = await b[0].local_leave_room("beta", "ephem")
        assert left_again == {"ok": True, "room": "ephem", "was_member": False}

        # Disconnecting alpha removes the last member and deletes the room so name can be reused open.
        await _stop(*a)
        await _until(lambda: store.room_members("ephem") == [])
        assert store.conn.execute("SELECT 1 FROM rooms WHERE name='ephem'").fetchone() is None
        reused = await b[0].local_join_room("beta", "ephem")
        assert reused == {"ok": True, "room": "ephem", "locked": False, "members": ["beta"]}

        # Id conflicts across direct, global broadcast, and another room.
        await b[0].local_join_room("beta", "other")
        r1 = await b[0].local_room_send("beta", "ephem", "msg1")
        assert r1["ok"] is True
        assert (await b[0].local_room_send("beta", "other", "msg2", mid=r1["id"]))["error"] == "id-conflict"
        assert (await b[0].local_send("beta", "*", "cast", mid=r1["id"]))["error"] == "id-conflict"
        assert (await b[0].local_send("beta", "alpha", "dm", mid=r1["id"]))["error"] == "id-conflict"

        # Startup clears stale rooms.
        await _stop(*b)
    finally:
        await broker.stop()

    # Re-opening BrokerStore runs startup(), clearing any leftover room state.
    store2 = BrokerStore(db_path)
    assert store2.list_rooms() == []


def test_room_frames_and_omi(tmp_path: Path, monkeypatch) -> None:
    binding = {"pid": os.getpid(), "socket": str(tmp_path / "s.sock"), "relay_socket": "r"}
    msg = {
        "id": str(uuid.uuid4()),
        "from": "alpha",
        "from_host": "ronin28",
        "to": "beta",
        "text": "hello room",
        "room": "sprint_1.auth",
    }
    claude_text = json.loads(claude_frames(binding, msg)[-1])["message"]["content"]
    assert claude_text.startswith(
        '<cross-session-message from="ronin28" from-name="alpha" from-mode="agentmailbus" room="sprint_1.auth">'
    )
    assert "broadcast=" not in claude_text

    oc = json.loads(opencode_frame(msg))
    assert 'room="sprint_1.auth"' in oc["content"]

    wake = tmp_path / "inbox" / "beta.jsonl"
    assert deliver_wake({"wake": str(wake)}, msg)
    wake_obj = json.loads(wake.read_text().strip())
    assert wake_obj["room"] == "sprint_1.auth"
    assert "broadcast" not in wake_obj

    seen_calls = []

    class _FakeProc:
        returncode = 0
        stderr = ""

    def fake_run(argv, **kwargs):
        seen_calls.append(argv)
        return _FakeProc()

    monkeypatch.setattr("subprocess.run", fake_run)
    assert OmiMirror(enabled=True).write(msg) is True
    assert "in room sprint_1.auth" in seen_calls[0][seen_calls[0].index("--summary") + 1]

    # dsh frame carries room and omits broadcast
    import socket as _socket

    received = []
    sock_path = tmp_path / "dsh.sock"
    srv = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
    srv.bind(str(sock_path))
    srv.listen(1)
    import threading

    def _accept():
        conn, _ = srv.accept()
        with conn:
            received.append(conn.recv(4096))

    t = threading.Thread(target=_accept, daemon=True)
    t.start()
    assert deliver_dsh({"socket": str(sock_path)}, msg) is True
    t.join(timeout=2)
    srv.close()
    dsh_obj = json.loads(received[0].decode())
    assert dsh_obj["room"] == "sprint_1.auth"
    assert "broadcast" not in dsh_obj


def test_mcp_room_tools() -> None:
    calls = []

    def rpc(payload):
        calls.append(payload)
        op = payload["op"]
        if op == "join_room":
            return {"ok": True, "room": payload["room"], "locked": bool(payload.get("key")), "members": ["alpha"]}
        if op == "leave_room":
            return {"ok": True, "room": payload["room"], "was_member": True}
        if op == "list_rooms":
            return {"ok": True, "rooms": [{"name": "r1", "locked": False, "joined": True, "members": ["alpha"]}]}
        if op == "room_send":
            return {"ok": True, "id": payload["id"], "room": payload["room"], "waiting": False, "recipients": ["beta"]}
        raise AssertionError(op)

    listed = handle_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, "alpha", rpc)
    assert [t["name"] for t in listed["result"]["tools"]] == [
        "send",
        "broadcast",
        "join_room",
        "leave_room",
        "room_send",
        "list_rooms",
    ]

    r_join = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "join_room", "arguments": {"room": "task-1", "key": "pw"}},
        },
        "alpha",
        rpc,
    )
    assert r_join["result"]["content"][0]["text"] == "joined room task-1 (locked); members: alpha"

    r_list = handle_request(
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "list_rooms", "arguments": {}}},
        "alpha",
        rpc,
    )
    assert "r1 [joined]: alpha" in r_list["result"]["content"][0]["text"]

    r_send = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "room_send", "arguments": {"room": "task-1", "text": "ping"}},
        },
        "alpha",
        rpc,
    )
    assert "room task-1 sent to 1: beta" in r_send["result"]["content"][0]["text"]

    r_leave = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "leave_room", "arguments": {"room": "task-1"}},
        },
        "alpha",
        rpc,
    )
    assert r_leave["result"]["content"][0]["text"] == "left room task-1"

    # not-in-room advises retry with the same id after joining
    def not_in_room_rpc(payload):
        return {"ok": False, "error": "not-in-room"}

    err = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "room_send", "arguments": {"room": "task-1", "text": "ping"}},
        },
        "alpha",
        not_in_room_rpc,
    )
    assert err["result"]["isError"] is True
    assert "not-in-room" in err["result"]["content"][0]["text"]
    assert "retry with this id" in err["result"]["content"][0]["text"]


def test_room_validation_and_limits(tmp_path: Path) -> None:
    assert check_room_key("") == ""
    assert check_room_key(None) == ""
    for bad in ("   ", "a\0b", "x" * 257, 123):
        try:
            check_room_key(bad)
        except ProtocolError as exc:
            assert exc.code == "bad-room-key"
        else:
            raise AssertionError(f"expected bad-room-key for {bad!r}")

    store = BrokerStore(tmp_path / "broker.db")
    for idx in range(MAX_ROOMS_PER_AGENT):
        err, _, _ = store.join_room(f"r-{idx}", "alpha", max_rooms=MAX_ROOMS_PER_AGENT)
        assert err == ""
    err, _, _ = store.join_room("r-overflow", "alpha", max_rooms=MAX_ROOMS_PER_AGENT)
    assert err == "too-many-rooms"


def test_cli_room_commands(tmp_path: Path, capsys) -> None:
    async def _run():
        store = BrokerStore(tmp_path / "broker.db")
        broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
        await broker.start()
        rec_a, rec_b = Recording(), Recording()
        try:
            a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
            b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)
            sock_a = str(tmp_path / "host-a" / "relay.sock")
            sock_b = str(tmp_path / "host-b" / "relay.sock")

            await asyncio.to_thread(
                cli_main, ["join", "--from", "alpha", "--room", "ops", "--key", "pw", "--relay-socket", sock_a]
            )
            await asyncio.to_thread(
                cli_main, ["join", "--from", "beta", "--room", "ops", "--key", "pw", "--relay-socket", sock_b]
            )
            await asyncio.to_thread(
                cli_main, ["rooms", "--from", "alpha", "--relay-socket", sock_a]
            )
            mid = str(uuid.uuid4())
            await asyncio.to_thread(
                cli_main,
                ["room-send", "--from", "alpha", "--room", "ops", "--text", "hi ops", "--id", mid, "--relay-socket", sock_a],
            )
            await _until(lambda: len(rec_b.messages) == 1)
            await asyncio.to_thread(cli_main, ["status", "--id", mid, "--relay-socket", sock_a])
            await asyncio.to_thread(cli_main, ["leave", "--from", "beta", "--room", "ops", "--relay-socket", sock_b])

            out = capsys.readouterr().out
            assert "joined ops locked: alpha" in out
            assert "ops\tlocked,joined\talpha,beta" in out
            assert f"{mid} room ops sent to 1: beta" in out
            assert f"{mid} room ops from alpha" in out
            assert "left ops" in out

            await _stop(*a)
            await _stop(*b)
        finally:
            await broker.stop()

    asyncio.run(_run())


def test_cli_room_commands_have_help(capsys) -> None:
    expected = {
        "join": ("--from", "--room", "--key"),
        "leave": ("--from", "--room"),
        "room-send": ("--from", "--room", "--text", "--id"),
        "rooms": ("--from", "--json"),
    }
    for command, flags in expected.items():
        with pytest.raises(SystemExit) as exc:
            cli_main([command, "--help"])
        assert exc.value.code == 0
        out = capsys.readouterr().out
        assert command in out
        for flag in flags:
            assert flag in out


def test_old_database_gains_room_tables_and_columns(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE agents (name TEXT PRIMARY KEY, host TEXT NOT NULL, harness TEXT NOT NULL,
                             online INTEGER NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE messages (id TEXT PRIMARY KEY, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                               from_host TEXT NOT NULL, text TEXT NOT NULL, priority TEXT NOT NULL,
                               created_at TEXT NOT NULL, state TEXT NOT NULL);
        CREATE TABLE broadcasts (id TEXT PRIMARY KEY, sender TEXT NOT NULL, text TEXT NOT NULL,
                                 priority TEXT NOT NULL, salt TEXT NOT NULL, created_at TEXT NOT NULL);
        """
    )
    conn.commit()
    conn.close()
    store = BrokerStore(path)
    err, members, locked = store.join_room("migrated", "alpha")
    assert err == "" and members == ["alpha"] and locked is False


def test_queued_room_copies_cancelled_on_leave_and_rejoin(tmp_path: Path) -> None:
    asyncio.run(_queued_cancelled(tmp_path))


async def _queued_cancelled(tmp_path: Path) -> None:
    db_path = tmp_path / "broker.db"
    store = BrokerStore(db_path)
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a = Recording()

    class NackingRecording:
        def __init__(self) -> None:
            self.messages: list[dict] = []
            self.nack_next = False

        def deliver(self, binding, message) -> bool:
            if self.nack_next:
                self.nack_next = False
                return False
            self.messages.append(message)
            return True

    rec_b = NackingRecording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)

        await a[0].local_join_room("alpha", "vault", key="k")
        await b[0].local_join_room("beta", "vault", key="k")

        # Nack a room message so it backs off in `queued`, then beta leaves before retry.
        rec_b.nack_next = True
        m_nack = await a[0].local_room_send("alpha", "vault", "secret-nacked")
        assert m_nack["ok"] is True
        await _until(lambda: store.get_message(copy_id(store.get_broadcast(m_nack["id"])["salt"], "beta"))["attempts"] == 1)

        # Leave and immediately rejoin; pre-leave queued room message must still never arrive.
        await b[0].local_leave_room("beta", "vault")
        await b[0].local_join_room("beta", "vault", key="k")
        # Direct message behind it MUST still flush normally.
        dm = await a[0].local_send("alpha", "beta", "direct-ok")
        assert dm["ok"] is True
        await _until(lambda: any(m["text"] == "direct-ok" for m in rec_b.messages))
        await asyncio.sleep(0.2)
        assert [m["text"] for m in rec_b.messages] == ["direct-ok"]

        # Simulate queued room copy left on leave without cancelling (e.g. nack race): _flush blocks it.
        m2 = await a[0].local_room_send("alpha", "vault", "secret-before-leave")
        cid2 = copy_id(store.get_broadcast(m2["id"])["salt"], "beta")
        await _until(lambda: any(m["text"] == "secret-before-leave" for m in rec_b.messages))
        await b[0].local_leave_room("beta", "vault")
        # Insert a synthetic queued room copy for a departed epoch and verify _flush skips/cancels it.
        bad_id = str(uuid.uuid4())
        store.insert_message(bad_id, "alpha", "beta", "stale-secret", "next", room="vault", room_epoch="dead-epoch")
        dm2 = await a[0].local_send("alpha", "beta", "after-stale")
        assert dm2["ok"] is True
        await _until(lambda: any(m["text"] == "after-stale" for m in rec_b.messages))
        assert store.get_message(bad_id)["state"] == "failed"
        assert all(m["text"] != "stale-secret" for m in rec_b.messages)

        await _stop(*a)
        await _stop(*b)
    finally:
        await broker.stop()
    assert cid2


def test_cross_incarnation_replay_status_privacy_and_id_probe(tmp_path: Path) -> None:
    asyncio.run(_cross_incarnation_and_privacy(tmp_path))


async def _cross_incarnation_and_privacy(tmp_path: Path) -> None:
    store = BrokerStore(tmp_path / "broker.db")
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b, rec_c = Recording(), Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)
        c = await _relay(tmp_path, "host-c", "gamma", broker.port, rec_c)

        # Direct send UUID must not be enumerable by non-member via room_send (not-in-room precedes id-conflict).
        dm = await a[0].local_send("alpha", "beta", "dm")
        await a[0].local_join_room("alpha", "vault", key="s1")
        await b[0].local_join_room("beta", "vault", key="s1")
        probe = await c[0].local_room_send("gamma", "vault", "probe", mid=dm["id"])
        assert probe == {"ok": False, "id": dm["id"], "error": "not-in-room"}

        # Send secret in vault epoch 1.
        msg = await a[0].local_room_send("alpha", "vault", "epoch1-secret")
        assert msg["ok"] is True
        await _until(lambda: any(m["text"] == "epoch1-secret" for m in rec_b.messages))

        # Status visible on sender host while alpha is in vault epoch 1.
        st_live = await a[0].local_status(msg["id"])
        assert st_live["ok"] is True and [r["name"] for r in st_live["recipients"]] == ["beta"]

        # Once alpha leaves, stale host-a can no longer enumerate beta, while host-b still sees its own copy.
        await a[0].local_leave_room("alpha", "vault")
        st_stale = await a[0].local_status(msg["id"])
        assert st_stale == {"ok": False, "id": msg["id"], "error": "unknown-message"}
        st_beta = await b[0].local_status(msg["id"])
        assert st_beta["ok"] is True and [r["name"] for r in st_beta["recipients"]] == ["beta"]

        # Empty and delete vault, recreate open with gamma, alpha joins and retries msg["id"] -> id-conflict!
        await b[0].local_leave_room("beta", "vault")
        assert store.room_members("vault") == []
        await c[0].local_join_room("gamma", "vault")
        await a[0].local_join_room("alpha", "vault")
        replay = await a[0].local_room_send("alpha", "vault", "epoch1-secret", mid=msg["id"])
        assert replay == {"ok": False, "id": msg["id"], "error": "id-conflict"}
        await asyncio.sleep(0.2)
        assert rec_c.messages == []

        await _stop(*a)
        await _stop(*b)
        await _stop(*c)
    finally:
        await broker.stop()


def test_mid_fanout_reregister_and_sync_binding_change(tmp_path: Path) -> None:
    asyncio.run(_mid_fanout_and_sync(tmp_path))


async def _mid_fanout_and_sync(tmp_path: Path) -> None:
    store = BrokerStore(tmp_path / "broker.db")
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b, rec_c = Recording(), Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)
        c = await _relay(tmp_path, "host-c", "charlie", broker.port, rec_c)

        await a[0].local_join_room("alpha", "vault", key="s")
        await b[0].local_join_room("beta", "vault", key="s")
        await c[0].local_join_room("charlie", "vault", key="s")

        orig_flush = broker._flush
        swapped = False

        async def hijack_flush(ws, name: str) -> bool:
            nonlocal swapped
            if not swapped and name == "beta":
                swapped = True
                # Charlie drops and re-registers without rejoining while beta flushes.
                broker._drop("host-c")
                await broker._register(
                    broker.conns["host-a"],
                    "host-a",
                    {"type": "register", "name": "charlie", "harness": "grok"},
                )
            return await orig_flush(ws, name)

        broker._flush = hijack_flush
        sent = await a[0].local_room_send("alpha", "vault", "no-leak-mid-fanout")
        assert sent["ok"] is True
        await _until(lambda: any(m["text"] == "no-leak-mid-fanout" for m in rec_b.messages))
        await asyncio.sleep(0.2)
        assert all(m["text"] != "no-leak-mid-fanout" for m in rec_a.messages)
        assert store.is_room_member("vault", "charlie") is False

        # Same-harness binding change on relay triggers unregister and clears alpha's room membership.
        assert store.is_room_member("vault", "alpha") is True
        save_binding(
            tmp_path / "host-a" / "sessions",
            {
                "name": "alpha",
                "harness": "grok",
                "pid": os.getpid(),
                "wake": str(tmp_path / "host-a" / "alpha-new.wake"),
                "socket": "",
            },
        )
        await a[0].sync()
        assert store.is_room_member("vault", "alpha") is False

        await _stop(*a)
        await _stop(*b)
        await _stop(*c)
    finally:
        await broker.stop()


def test_concurrent_locked_join_and_non_string_socket_inputs(tmp_path: Path) -> None:
    asyncio.run(_concurrent_and_inputs(tmp_path))


async def _concurrent_and_inputs(tmp_path: Path) -> None:
    store = BrokerStore(tmp_path / "broker.db")
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b = Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)

        # Concurrent join_room against the same new locked room serializes cleanly off-loop.
        r1, r2 = await asyncio.gather(
            a[0].local_join_room("alpha", "race-room", key="same-key"),
            b[0].local_join_room("beta", "race-room", key="same-key"),
        )
        assert r1["ok"] is True and r2["ok"] is True
        assert store.room_members("race-room") == ["alpha", "beta"]

        # Falsy non-string inputs on local Unix socket must be rejected with bad-name, not coerced.
        from agentmailbus.localcall import local_rpc

        sock_a = tmp_path / "host-a" / "relay.sock"
        bad_join = await asyncio.to_thread(
            local_rpc, sock_a, {"op": "join_room", "from": "alpha", "room": 0}
        )
        assert bad_join == {"ok": False, "error": "bad-name"}
        bad_list = await asyncio.to_thread(
            local_rpc, sock_a, {"op": "list_rooms", "from": False}
        )
        assert bad_list == {"ok": False, "error": "bad-name"}

        await _stop(*a)
        await _stop(*b)
    finally:
        await broker.stop()


def test_mcp_strict_args_bad_type_and_alone_room(capsys) -> None:
    calls: list[dict] = []

    def rpc(payload):
        calls.append(payload)
        if payload["op"] == "room_send":
            return {"ok": True, "id": payload["id"], "room": payload["room"], "waiting": False, "recipients": []}
        return {"ok": False, "error": "bad-type"}

    # Unknown args rejected across room and send tools (e.g. password instead of key).
    bad_pw = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "join_room", "arguments": {"room": "vault", "password": "secret"}},
        },
        "alpha",
        rpc,
    )
    assert bad_pw["result"]["isError"] is True
    assert "bad-arguments" in bad_pw["result"]["content"][0]["text"]

    bad_extra_send = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "room_send", "arguments": {"room": "vault", "text": "hi", "to": "beta"}},
        },
        "alpha",
        rpc,
    )
    assert bad_extra_send["result"]["isError"] is True
    assert "bad-arguments" in bad_extra_send["result"]["content"][0]["text"]

    bad_list = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "list_rooms", "arguments": {"from": "alpha"}},
        },
        "alpha",
        rpc,
    )
    assert bad_list["result"]["isError"] is True
    assert "bad-arguments" in bad_list["result"]["content"][0]["text"]

    send_id = str(uuid.uuid4())
    bad_send_room = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "send", "arguments": {"to": "beta", "text": "hi", "room": "vault", "id": send_id}},
        },
        "alpha",
        rpc,
    )
    assert bad_send_room["result"]["isError"] is True
    assert send_id in bad_send_room["result"]["content"][0]["text"]
    assert "unexpected argument(s): room" in bad_send_room["result"]["content"][0]["text"]

    cast_id = str(uuid.uuid4())
    bad_cast_room = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "broadcast", "arguments": {"text": "hi", "room": "vault", "id": cast_id}},
        },
        "alpha",
        rpc,
    )
    assert bad_cast_room["result"]["isError"] is True
    assert cast_id in bad_cast_room["result"]["content"][0]["text"]
    assert "unexpected argument(s): room" in bad_cast_room["result"]["content"][0]["text"]
    assert calls == []

    # Alone in room returns sent to 0: reached nobody.
    alone = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "room_send", "arguments": {"room": "vault", "text": "echo?"}},
        },
        "alpha",
        rpc,
    )
    assert "room vault sent to 0: reached nobody" in alone["result"]["content"][0]["text"]

    # bad-type from an older broker is terminal (no misleading retry advice).
    old_broker = handle_request(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "room_send", "arguments": {"room": "vault", "text": "hi"}},
        },
        "alpha",
        lambda p: {"ok": False, "error": "bad-type"},
    )
    assert "bad-type" in old_broker["result"]["content"][0]["text"]
    assert "not retryable as is" in old_broker["result"]["content"][0]["text"]

    # CLI _room_rpc uses bad-room-key for surrogate --key and omits --id on join.
    from agentmailbus.cli import _room_rpc

    try:
        _room_rpc(Path("/tmp/nonexistent.sock"), {"op": "join_room", "from": "alpha", "room": "r", "key": "\udcff"})
    except SystemExit as exc:
        assert str(exc).startswith("bad-room-key:")
    else:
        raise AssertionError("expected bad-room-key")

    try:
        _room_rpc(Path("/tmp/nonexistent.sock"), {"op": "join_room", "from": "alpha", "room": "r"}, sender="alpha")
    except SystemExit as exc:
        assert "this attempt sent nothing" in str(exc)
        assert "--id" not in str(exc)
    else:
        raise AssertionError("expected relay-down")

    # broadcast and send reject unexpected `room` argument rather than silently ignoring it.
    for tool_name, extra_args in (
        ("broadcast", {"text": "secret", "room": "vault"}),
        ("send", {"to": "beta", "text": "secret", "room": "vault"}),
    ):
        bad = handle_request(
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": extra_args},
            },
            "alpha",
            lambda p: (_ for _ in ()).throw(AssertionError(f"unexpected rpc: {p}")),
        )
        assert bad["result"]["isError"] is True
        assert "bad-arguments" in bad["result"]["content"][0]["text"]


def test_duplicate_register_keeps_rooms_and_unregister_fails_inflight(tmp_path: Path) -> None:
    asyncio.run(_dup_reg_and_unregister(tmp_path))


async def _dup_reg_and_unregister(tmp_path: Path) -> None:
    store = BrokerStore(tmp_path / "broker.db")
    broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
    await broker.start()
    rec_a, rec_b = Recording(), Recording()
    try:
        a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
        b = await _relay(tmp_path, "host-b", "beta", broker.port, rec_b)

        await a[0].local_join_room("alpha", "vault", key="s")
        await b[0].local_join_room("beta", "vault", key="s")
        assert store.room_members("vault") == ["alpha", "beta"]

        # Duplicate register from the same live relay must preserve alpha's live rooms.
        await broker._register(
            broker.conns["host-a"],
            "host-a",
            {"type": "register", "name": "alpha", "harness": "grok"},
        )
        assert store.room_members("vault") == ["alpha", "beta"]

        # In-flight delivered room copy becomes failed (not queued) when beta unregisters.
        cid = str(uuid.uuid4())
        store.insert_message(cid, "alpha", "beta", "inflight", "next", room="vault", room_epoch=store.room_epoch("vault"))
        store.claim(cid)
        assert store.get_message(cid)["state"] == "delivered"
        await broker._unregister("host-b", {"type": "unregister", "name": "beta"})
        assert store.get_message(cid)["state"] == "failed"
        assert store.room_members("vault") == ["alpha"]

        await _stop(*a)
        await _stop(*b)
    finally:
        await broker.stop()


def test_migrated_pre_epoch_rows_isolated_from_status_and_flush(tmp_path: Path) -> None:
    path = tmp_path / "pre_epoch.db"
    conn = sqlite3.connect(path)
    mid = str(uuid.uuid4())
    cid = str(uuid.uuid4())
    conn.executescript(
        f"""
        CREATE TABLE agents (name TEXT PRIMARY KEY, host TEXT NOT NULL, harness TEXT NOT NULL,
                             online INTEGER NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE messages (id TEXT PRIMARY KEY, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                               from_host TEXT NOT NULL, text TEXT NOT NULL, priority TEXT NOT NULL,
                               created_at TEXT NOT NULL, state TEXT NOT NULL,
                               attempts INTEGER NOT NULL DEFAULT 0, not_before TEXT NOT NULL DEFAULT '',
                               finished_at TEXT NOT NULL DEFAULT '', delivered_at TEXT NOT NULL DEFAULT '',
                               broadcast TEXT NOT NULL DEFAULT '', room TEXT NOT NULL DEFAULT '');
        CREATE TABLE broadcasts (id TEXT PRIMARY KEY, sender TEXT NOT NULL, text TEXT NOT NULL,
                                 priority TEXT NOT NULL, salt TEXT NOT NULL, created_at TEXT NOT NULL,
                                 from_host TEXT NOT NULL DEFAULT '', room TEXT NOT NULL DEFAULT '');
        INSERT INTO broadcasts VALUES ('{mid}', 'alpha', 'old', 'next', 'salt', '2026-10-01T00:00:00+00:00', 'host-a', 'vault');
        INSERT INTO messages VALUES ('{cid}', 'alpha', 'beta', 'host-a', 'old', 'next', '2026-10-01T00:00:00+00:00', 'acked', 0, '', '2026-10-01T00:00:01+00:00', '2026-10-01T00:00:00+00:00', '{mid}', 'vault');
        """
    )
    conn.commit()
    conn.close()

    async def _check() -> None:
        store = BrokerStore(path)
        assert store.get_message(cid)["room_epoch"] == "legacy"
        assert store.get_broadcast(mid)["room_epoch"] == "legacy"
        broker = Broker(store, "test-token", parse_allow(["127.0.0.0/8"]), "127.0.0.1", 0)
        await broker.start()
        rec_a = Recording()
        try:
            a = await _relay(tmp_path, "host-a", "alpha", broker.port, rec_a)
            await a[0].local_join_room("alpha", "vault")
            # Re-joining recreated `vault` must NOT leak migrated `legacy` room receipt recipients.
            st = await a[0].local_status(mid)
            assert st == {"ok": False, "id": mid, "error": "unknown-message"}
            await _stop(*a)
        finally:
            await broker.stop()

    asyncio.run(_check())
