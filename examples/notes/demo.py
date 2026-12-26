#!/usr/bin/env python3
"""
Two-client offline-first Notes synchronization demo for Synchro.

Uses only the Python standard library (sqlite3, urllib, hmac, threading) and
two independent local SQLite databases to demonstrate:
1. Initial connect and scope rebuild into local SQLite.
2. Live SSE wakeup hints (GET /sync/events) on cross-client writes.
3. Local offline edit, concurrent online edit, server conflict detection,
   and eventual convergence of both SQLite databases.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any


SYNCHRO_URL = os.environ.get("SYNCHRO_URL", "http://127.0.0.1:8080").rstrip("/")
JWT_SECRET = os.environ.get("JWT_SECRET", "synchro-local-dev-secret-change-me-32b")
USER_ID = os.environ.get("DEMO_USER_ID", "demo-user-1")


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def mint_dev_jwt(sub: str, secret: str) -> str:
    header = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    now = int(time.time())
    payload = b64url(
        json.dumps(
            {"sub": sub, "iat": now, "exp": now + 3600},
            separators=(",", ":"),
        ).encode()
    )
    signing_input = f"{header}.{payload}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header}.{payload}.{b64url(sig)}"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def http_json(method: str, path: str, token: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        f"{SYNCHRO_URL}{path}",
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "X-Client-Version": "1.0.0",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        return exc.code, json.loads(raw) if raw else {}


class LocalNotesClient:
    def __init__(self, name: str, db_path: str, token: str) -> None:
        self.name = name
        self.client_id = f"notes-{name}-{uuid.uuid4().hex[:8]}"
        self.token = token
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notes (
                id TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                deleted_at TEXT,
                server_version TEXT
            )
            """
        )
        self.conn.commit()
        self.generation: int = 0
        self.schema_ref: dict[str, Any] = {}
        self.notes_table_id: str = ""
        self.fields: dict[str, str] = {}
        self.scope_id: str = f"user:{USER_ID}"
        self.scope_set_version: int = 0
        self.scope_cursor: str | None = None
        self.pending_mutations: list[dict[str, Any]] = []

    def connect_and_rebuild(self) -> None:
        status, resp = http_json(
            "POST",
            "/sync/connect",
            self.token,
            {
                "client_id": self.client_id,
                "platform": "linux",
                "app_version": "1.0.0",
                "protocol_version": 3,
                "schema": {"version": 0, "hash": ""},
                "scope_set_version": 0,
                "known_scopes": {},
            },
        )
        if status != 200:
            raise RuntimeError(f"{self.name} connect failed ({status}): {resp}")
        self.generation = int(resp["client_generation"])
        self.scope_set_version = int(resp.get("scope_set_version", 0))
        self.schema_ref = {
            "version": int(resp["schema"]["version"]),
            "hash": resp["schema"]["hash"],
        }
        manifest = resp["schema_definition"]
        notes_tbl = next(t for t in manifest["tables"] if t["name"] == "notes")
        self.notes_table_id = notes_tbl["table_id"]
        self.fields = {col["name"]: col["field_id"] for col in notes_tbl["fields"]}

        # Initial rebuild for the user's personal scope.
        rebuild_id = str(uuid.uuid4())
        cursor = None
        while True:
            st, rresp = http_json(
                "POST",
                "/sync/rebuild",
                self.token,
                {
                    "client_id": self.client_id,
                    "client_generation": self.generation,
                    "schema": self.schema_ref,
                    "scope": self.scope_id,
                    "rebuild_id": rebuild_id,
                    "cursor": cursor,
                    "limit": 100,
                },
            )
            if st != 200:
                raise RuntimeError(f"{self.name} rebuild failed ({st}): {rresp}")
            for rec in rresp.get("records", []):
                self._apply_wire_row(rec["row"], rec["server_version"])
            if not rresp.get("has_more"):
                self.scope_cursor = rresp["final_scope_cursor"]
                break
            cursor = rresp["cursor"]

    def _apply_wire_row(self, row: dict[str, Any], server_version: str) -> None:
        f = self.fields
        self.conn.execute(
            """
            INSERT INTO notes (id, owner_id, title, body, updated_at, deleted_at, server_version)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                owner_id = excluded.owner_id,
                title = excluded.title,
                body = excluded.body,
                updated_at = excluded.updated_at,
                deleted_at = excluded.deleted_at,
                server_version = excluded.server_version
            """,
            (
                row[f["id"]],
                row[f["owner_id"]],
                row[f["title"]],
                row[f["body"]],
                row[f["updated_at"]],
                row.get(f["deleted_at"]),
                server_version,
            ),
        )
        self.conn.commit()

    def write_local_note(self, note_id: str, title: str, body: str, op: str) -> None:
        ts = now_iso()
        existing = self.conn.execute(
            "SELECT server_version FROM notes WHERE id = ?", (note_id,)
        ).fetchone()
        base_version = existing[0] if existing else None
        self.conn.execute(
            """
            INSERT INTO notes (id, owner_id, title, body, updated_at, deleted_at, server_version)
            VALUES (?, ?, ?, ?, ?, NULL, ?)
            ON CONFLICT(id) DO UPDATE SET
                title = excluded.title,
                body = excluded.body,
                updated_at = excluded.updated_at
            """,
            (note_id, USER_ID, title, body, ts, base_version),
        )
        self.conn.commit()
        f = self.fields
        mutation: dict[str, Any] = {
            "mutation_id": str(uuid.uuid4()),
            "table": self.notes_table_id,
            "authored_schema": self.schema_ref,
            "op": op,
            "pk": {f["id"]: note_id},
            "columns": {
                f["owner_id"]: USER_ID,
                f["title"]: title,
                f["body"]: body,
            },
            "client_version": ts,
        }
        if base_version is not None:
            mutation["base_version"] = base_version
        self.pending_mutations.append(mutation)

    def push_pending(self) -> list[dict[str, Any]]:
        if not self.pending_mutations:
            return []
        batch = list(self.pending_mutations)
        status, resp = http_json(
            "POST",
            "/sync/push",
            self.token,
            {
                "client_id": self.client_id,
                "client_generation": self.generation,
                "batch_id": str(uuid.uuid4()),
                "schema": self.schema_ref,
                "mutations": batch,
            },
        )
        if status != 200:
            raise RuntimeError(f"{self.name} push failed ({status}): {resp}")
        self.pending_mutations.clear()
        results = resp.get("accepted", []) + resp.get("rejected", [])
        for res in results:
            if res.get("server_row") is not None and res.get("server_version"):
                self._apply_wire_row(res["server_row"], res["server_version"])
        return results

    def pull(self, retries: int = 20) -> int:
        applied = 0
        for _ in range(retries):
            status, resp = http_json(
                "POST",
                "/sync/pull",
                self.token,
                {
                    "client_id": self.client_id,
                    "client_generation": self.generation,
                    "schema": self.schema_ref,
                    "scope_set_version": self.scope_set_version,
                    "scopes": {self.scope_id: {"cursor": self.scope_cursor}},
                    "limit": 100,
                },
            )
            if status == 503 and resp.get("error", {}).get("code") == "capture_pending":
                time.sleep(0.05)
                continue
            if status != 200:
                raise RuntimeError(f"{self.name} pull failed ({status}): {resp}")
            for ch in resp.get("changes", []):
                if ch["op"] == "upsert" and ch.get("row") is not None:
                    self._apply_wire_row(ch["row"], ch["server_version"])
                    applied += 1
            if self.scope_id in resp.get("scope_cursors", {}):
                self.scope_cursor = resp["scope_cursors"][self.scope_id]
            if not resp.get("has_more"):
                return applied
        raise RuntimeError(f"{self.name} pull timed out awaiting capture")

    def dump_notes(self) -> list[tuple[Any, ...]]:
        return self.conn.execute(
            "SELECT id, owner_id, title, body FROM notes ORDER BY id"
        ).fetchall()


def start_sse_listener(client: LocalNotesClient, ready_evt: threading.Event, invalidate_evt: threading.Event, stop_evt: threading.Event) -> threading.Thread:
    def run() -> None:
        req = urllib.request.Request(
            f"{SYNCHRO_URL}/sync/events",
            method="GET",
            headers={
                "Authorization": f"Bearer {client.token}",
                "Accept": "text/event-stream",
                "Accept-Encoding": "identity",
                "X-Client-Version": "1.0.0",
                "X-Synchro-Client-ID": client.client_id,
                "X-Synchro-Client-Generation": str(client.generation),
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                current_event = None
                for raw_line in resp:
                    if stop_evt.is_set():
                        return
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if line.startswith("event:"):
                        current_event = line.split(":", 1)[1].strip()
                    elif line == "":
                        if current_event == "ready":
                            ready_evt.set()
                        elif current_event == "invalidate":
                            invalidate_evt.set()
                        current_event = None
        except Exception:
            pass

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def main() -> int:
    token = mint_dev_jwt(USER_ID, JWT_SECRET)
    with tempfile.TemporaryDirectory(prefix="synchro-notes-demo-") as tmp:
        client_a = LocalNotesClient("client-a", os.path.join(tmp, "client_a.sqlite"), token)
        client_b = LocalNotesClient("client-b", os.path.join(tmp, "client_b.sqlite"), token)

        client_a.connect_and_rebuild()
        print("OK Client A connected and rebuilt local SQLite")
        client_b.connect_and_rebuild()
        print("OK Client B connected and rebuilt local SQLite")

        sse_ready = threading.Event()
        sse_invalidate = threading.Event()
        sse_stop = threading.Event()
        start_sse_listener(client_b, sse_ready, sse_invalidate, sse_stop)
        if not sse_ready.wait(timeout=10):
            raise RuntimeError("Client B did not receive SSE ready event")
        print("OK Client B subscribed to live wakeup stream (GET /sync/events)")

        note_id = str(uuid.uuid4())
        client_a.write_local_note(note_id, "Launch Checklist", "Ship Synchro quickstart", op="insert")
        res = client_a.push_pending()
        require(bool(res) and res[0]["status"] == "applied", f"unexpected push result: {res}")
        print(f"OK Client A created note {note_id} locally and pushed")

        if not sse_invalidate.wait(timeout=10):
            raise RuntimeError("Client B did not receive SSE invalidate wakeup")
        print("OK Client B received live SSE invalidate wakeup")

        client_b.pull()
        require(client_b.dump_notes() == client_a.dump_notes(), "Client B did not converge after pull")
        print("OK Client B pulled note and local SQLite databases match")

        # Simulate offline edit on Client A while Client B edits online and pushes.
        client_a.write_local_note(note_id, "Launch Checklist (Offline A)", "Edited while offline", op="update")
        print("OK Client A edited note offline in local SQLite")

        client_b.write_local_note(note_id, "Launch Checklist (Online B)", "Edited online by B", op="update")
        res_b = client_b.push_pending()
        require(bool(res_b) and res_b[0]["status"] == "applied", f"unexpected B push result: {res_b}")
        print("OK Client B pushed concurrent online edit")

        # Client A comes back online and pushes its stale base_version -> conflict resolved authoritatively.
        res_a = client_a.push_pending()
        require(bool(res_a) and res_a[0]["status"] == "conflict", f"expected conflict, got {res_a}")
        # Client B pulls first (its push capture fence guarantees WAL materialization of B's update),
        # then Client A pulls the materialized state so both SQLite databases converge.
        client_b.pull()
        client_a.pull()
        notes_a = client_a.dump_notes()
        notes_b = client_b.dump_notes()
        require(notes_a == notes_b, f"Clients did not converge: A={notes_a} B={notes_b}")
        matching = [row for row in notes_a if row[0] == note_id]
        require(
            len(matching) == 1
            and matching[0][1] == "Launch Checklist (Online B)"
            and matching[0][2] == "Edited online by B",
            f"Expected winning authoritative note for {note_id}, got {matching}",
        )
        print("OK Concurrent edit resolved via server conflict; both SQLite databases converged to winning online edit")
        sse_stop.set()
    return 0


if __name__ == "__main__":
    sys.exit(main())
