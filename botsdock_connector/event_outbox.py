"""Persist durable events until the server confirms receipt."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import uuid
import time


def is_durable(message):
    if message.get("type") == "connector.event":
        return message.get("event_type") not in {"assistant.delta", "command.output", "plan.delta", "reasoning.delta"}
    return message.get("type") == "app_server.event" and message.get("event_type") in {
        "assistant.message", "turn.completed", "turn.failed", "turn.cancelled",
        "user_input.requested", "user_input.resolved", "approval.requested", "approval.resolved",
        "file.changed", "plan.updated", "reasoning.summary", "command.completed",
    }


class EventOutbox(asyncio.Queue):
    def __init__(self, server: str, machine_id: str):
        super().__init__(maxsize=1000)
        directory = Path.home() / '.botsdock' / 'outbox'
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        key = hashlib.sha256(f'{server.rstrip("/")}:{machine_id}'.encode()).hexdigest()
        path = directory / f'{key}.sqlite'
        self.retries = 0
        self.active_turns = {}
        self.runtime_errors = {}
        self.last_ack = None
        self.database = sqlite3.connect(path)
        os.chmod(path, 0o600)
        self.database.execute('CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, message TEXT NOT NULL)')
        columns = {row[1] for row in self.database.execute("PRAGMA table_info(events)")}
        if 'sent' not in columns:
            self.database.execute("ALTER TABLE events ADD COLUMN sent REAL DEFAULT 0")
        if "queued" not in columns:
            self.database.execute("ALTER TABLE events ADD COLUMN queued REAL DEFAULT 0")
        self.database.execute("UPDATE events SET sent=0")
        self.database.execute("CREATE TABLE IF NOT EXISTS health (id INTEGER PRIMARY KEY, data TEXT)")
        self.database.execute("DELETE FROM health")
        self.database.commit()

    async def put(self, message):
        if is_durable(message):
            self.put_nowait(message)
        else:
            await super().put(message)

    def put_nowait(self, message):
        turn = message.get("turn_id")
        provider = message.get("provider")
        if provider and message.get("event_type") in {"turn.completed", "turn.failed"}:
            payload = message.get("payload") or {}
            error = payload.get("error")
            code = error.get("code") if isinstance(error, dict) else error
            if code in ("provider_auth_required", "auth_required", "unauthenticated", "app_server_unauthorized"):
                self.runtime_errors[provider] = "auth_required"
            elif code in ("provider_runtime_missing", "misconfigured", "missing_credentials"):
                self.runtime_errors[provider] = "misconfigured"
            elif message.get("event_type") == "turn.completed" and payload.get("status") != "failed":
                self.runtime_errors.pop(provider, None)
        if turn and message.get("event_type") == "turn.started":
            self.active_turns[turn] = (message.get("thread_id"), message.get("provider"))
        elif turn and message.get("event_type") in {"turn.completed", "turn.failed", "turn.cancelled"}:
            self.active_turns.pop(turn, None)
        if is_durable(message):
            message = dict(message)
            if not message.get('event_id'):
                message['event_id'] = f'evt_{uuid.uuid4().hex}'
            with self.database:
                self.database.execute('INSERT OR IGNORE INTO events (id, message, queued) VALUES (?, ?, ?)',
                                      (message['event_id'], json.dumps(message), time.time()))
        if self.full() and is_durable(message):
            # The writer's retry loop will send it from disk.
            return
        super().put_nowait(message)

    def pending(self):
        return [json.loads(row[0]) for row in
                self.database.execute('SELECT message FROM events ORDER BY rowid')]

    def health(self, providers):
        now = int(time.time())
        count, oldest = self.database.execute("SELECT COUNT(*), MIN(queued) FROM events").fetchone()
        if count and oldest and now - oldest > 60:
            providers = {key: "degraded" if value == "ready" else value for key, value in providers.items()}
        data = dict(timestamp=now, last_ack=self.last_ack, pending=count, retries=self.retries,
                    oldest_seconds=now-int(oldest) if oldest else 0, active=len(self.active_turns),
                    providers=providers)
        with self.database:
            self.database.execute("INSERT OR REPLACE INTO health VALUES (1, ?)", (json.dumps(data),))
        return data

    def due(self, limit=64):
        rows = self.database.execute(
            "SELECT message FROM events WHERE sent <= ? ORDER BY rowid LIMIT ?",
            (time.time() - 15, limit))
        return [json.loads(row[0]) for row in rows]

    def claim(self, message):
        with self.database:
            now = time.time()
            return self.database.execute(
                "UPDATE events SET sent=? WHERE id=? AND sent <= ?",
                (now, message['event_id'], now - 15)).rowcount > 0

    def acknowledge(self, message):
        event = message.get('event') or {}
        event_id = message.get('event_id') or event.get('id')
        if event_id:
            self.last_ack = int(time.time())
            with self.database:
                self.database.execute('DELETE FROM events WHERE id = ?', (event_id,))

    def close(self):
        self.database.close()
