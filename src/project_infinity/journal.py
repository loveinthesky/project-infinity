"""Local Infinity work journal backed by the existing SQLite ledger.

Use a private local state directory. Store sanitized summaries and evidence
references in JSON objects. The caller owns redaction and state derivation.
Each project/task has one ordered stream. Cursor 0 denotes an empty stream.
"""

import json
from pathlib import Path

from .ledger import identifier, ledger


CHECKPOINT_VERSION = 1
MAX_RECORD_BYTES = 16 * 1024
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS journal_tasks (
        project TEXT NOT NULL, task TEXT NOT NULL,
        cursor INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (project, task)
    )""",
    """CREATE TABLE IF NOT EXISTS journal_events (
        project TEXT NOT NULL, task TEXT NOT NULL, cursor INTEGER NOT NULL,
        event_id TEXT NOT NULL, body TEXT NOT NULL,
        recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (project, task, cursor),
        UNIQUE (project, task, event_id),
        FOREIGN KEY (project, task) REFERENCES journal_tasks(project, task)
    )""",
    """CREATE TABLE IF NOT EXISTS journal_checkpoints (
        project TEXT NOT NULL, task TEXT NOT NULL,
        cursor INTEGER NOT NULL, version INTEGER NOT NULL, state TEXT NOT NULL,
        PRIMARY KEY (project, task),
        FOREIGN KEY (project, task) REFERENCES journal_tasks(project, task)
    )""",
)


class JournalConflict(ValueError):
    """The event identity or expected stream position conflicts with storage."""


def _encode(record):
    if not isinstance(record, dict):
        raise ValueError("Expected a JSON object")
    encoded = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if len(encoded) > MAX_RECORD_BYTES:
        raise ValueError("Store a compact record or an evidence reference")
    return encoded


def _validate_cursor(cursor):
    if type(cursor) is not int or not 0 <= cursor < 2**63:
        raise ValueError("Expected a nonnegative SQLite integer cursor")


class WorkJournal:
    def __init__(self, path):
        self.path = Path(path)
        with ledger(self.path) as db:
            for statement in SCHEMA:
                db.execute(statement)

    def append(self, project, task, event_id, payload, *, after):
        """Append after the expected cursor and return the event's cursor.

        Retry with the same event ID, payload and predecessor, even if the
        stream has advanced. Conflicting retries and cursor gaps are refused.
        """
        scope = (identifier(project), identifier(task))
        identifier(event_id)
        _validate_cursor(after)
        body = _encode(payload)
        with ledger(self.path) as db:
            prior = db.execute(
                """SELECT cursor, body FROM journal_events
                   WHERE project=? AND task=? AND event_id=?""",
                (*scope, event_id),
            ).fetchone()
            if prior:
                if prior["cursor"] != after + 1 or prior["body"] != body:
                    raise JournalConflict("Event ID already used for a different append")
                return prior["cursor"]
            db.execute("INSERT OR IGNORE INTO journal_tasks(project, task) VALUES (?,?)", scope)
            updated = db.execute(
                "UPDATE journal_tasks SET cursor=cursor+1 WHERE project=? AND task=? AND cursor=?",
                (*scope, after),
            )
            if updated.rowcount != 1:
                raise JournalConflict("Append predecessor does not match the current cursor")
            cursor = after + 1
            db.execute(
                """INSERT INTO journal_events(project, task, cursor, event_id, body)
                   VALUES (?,?,?,?,?)""",
                (*scope, cursor, event_id, body),
            )
            return cursor

    def checkpoint(self, project, task, state, *, through):
        """Publish compact state through the current cursor in one transaction.

        Derive state from recovery and pass its cursor as `through`. An
        intervening append invalidates the write. Identical retries are safe.
        """
        scope = (identifier(project), identifier(task))
        _validate_cursor(through)
        body = _encode(state)
        with ledger(self.path) as db:
            db.execute("INSERT OR IGNORE INTO journal_tasks(project, task) VALUES (?,?)", scope)
            prior = db.execute(
                "SELECT cursor, version, state FROM journal_checkpoints WHERE project=? AND task=?",
                scope,
            ).fetchone()
            if prior and prior["version"] != CHECKPOINT_VERSION:
                raise ValueError("Unsupported checkpoint version")
            if prior and prior["cursor"] == through:
                if prior["state"] != body:
                    raise JournalConflict("Different checkpoint already exists at this cursor")
                return
            head = db.execute(
                "SELECT cursor FROM journal_tasks WHERE project=? AND task=?", scope
            ).fetchone()["cursor"]
            if head != through:
                raise JournalConflict("Checkpoint cursor does not match the current cursor")
            db.execute(
                """INSERT INTO journal_checkpoints(project, task, cursor, version, state)
                   VALUES (?,?,?,?,?)
                   ON CONFLICT(project, task) DO UPDATE SET
                       cursor=excluded.cursor, version=excluded.version, state=excluded.state""",
                (*scope, through, CHECKPOINT_VERSION, body),
            )

    def recover(self, project, task):
        """Return the checkpoint, ordered event delta, and head from one snapshot."""
        scope = (identifier(project), identifier(task))
        with ledger(self.path) as db:
            row = db.execute(
                "SELECT cursor FROM journal_tasks WHERE project=? AND task=?", scope
            ).fetchone()
            head = row["cursor"] if row else 0
            row = db.execute(
                "SELECT cursor, version, state FROM journal_checkpoints WHERE project=? AND task=?",
                scope,
            ).fetchone()
            checkpoint = None
            through = 0
            if row:
                if row["version"] != CHECKPOINT_VERSION:
                    raise ValueError("Unsupported checkpoint version")
                through = row["cursor"]
                checkpoint = {**dict(row), "state": json.loads(row["state"])}
            events = []
            for row in db.execute(
                """SELECT cursor, event_id, body, recorded_at FROM journal_events
                   WHERE project=? AND task=? AND cursor>? ORDER BY cursor""",
                (*scope, through),
            ):
                if row["cursor"] != through + len(events) + 1:
                    raise JournalConflict("Missing journal event")
                events.append({
                    "cursor": row["cursor"], "event_id": row["event_id"],
                    "payload": json.loads(row["body"]), "recorded_at": row["recorded_at"],
                })
            if through + len(events) != head:
                raise JournalConflict("Journal cursor does not match recovered events")
            return {"checkpoint": checkpoint, "events": events, "cursor": head}
