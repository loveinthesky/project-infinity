"""Project Infinity local workforce ledger and shadow decisions."""

import hashlib
import os
import re
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}", value):
        raise ValueError("Expected a bounded non-secret identifier")
    return value


def file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def scoped_file(root, name):
    root = root.resolve()
    path = (root / name).resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError("Expected a regular file inside the selected root")
    return path


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
 id TEXT PRIMARY KEY, task TEXT NOT NULL, provider TEXT NOT NULL,
 instance TEXT NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL,
 billing TEXT NOT NULL, started INTEGER NOT NULL, ended INTEGER,
 outcome TEXT, verified INTEGER DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS active_task ON runs(task) WHERE ended IS NULL;
CREATE TABLE IF NOT EXISTS events (
 run TEXT REFERENCES runs(id), seq INTEGER, kind TEXT, subject TEXT,
 digest TEXT, reason TEXT, at INTEGER, PRIMARY KEY(run, seq)
);
CREATE TABLE IF NOT EXISTS meters (
 provider TEXT, instance TEXT, window TEXT, at INTEGER, resets INTEGER,
 remaining INTEGER, confidence TEXT, PRIMARY KEY(provider, instance, window, at)
);
CREATE TABLE IF NOT EXISTS reservations (
 task TEXT PRIMARY KEY, provider TEXT, instance TEXT, expires INTEGER NOT NULL,
 amount INTEGER NOT NULL
);
"""


@contextmanager
def ledger(path):
    if not path.parent.is_dir():
        raise ValueError("Create a private local state directory first")
    if path.is_symlink():
        raise ValueError("Use a regular local ledger file")
    # Windows inherits the private directory's ACL. On POSIX restrict the file as well.
    if os.name == "posix":
        descriptor = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        try:
            if os.fstat(descriptor).st_mode & 0o077:
                raise ValueError("Ledger access must be owner-only")
        finally:
            os.close(descriptor)
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript(SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            yield db


def start(db, run, task, provider, instance, model, effort, billing, now):
    if billing not in {"local", "subscription", "api-credit", "paid", "unknown"}:
        raise ValueError("Unknown billing class")
    fields = tuple(map(identifier, (run, task, provider, instance, model, effort, billing)))
    db.execute("INSERT INTO runs(id,task,provider,instance,model,effort,billing,started) "
               "VALUES (?,?,?,?,?,?,?,?)", (*fields, now))


def active(db, run):
    row = db.execute("SELECT * FROM runs WHERE id=? AND ended IS NULL", (run,)).fetchone()
    if row is None:
        raise ValueError("Expected an active run")
    return row


def record(db, run, kind, subject, digest, now, reason=None):
    row = active(db, run)
    if kind not in {"read", "screenshot", "test", "artifact", "failure", "progress", "heartbeat", "tool"}:
        raise ValueError("Unknown event kind")
    identifier(subject)
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("Expected a SHA-256 digest")
    if reason not in {None, "verification", "changed-input", "transient", "scheduled"}:
        raise ValueError("Unknown repeat reason")
    prior = db.execute("SELECT MAX(seq), MAX(at) FROM events WHERE run=?", (run,)).fetchone()
    if now < max(row["started"], prior[1] or 0):
        raise ValueError("Event clock moved backwards")
    if kind in {"read", "screenshot", "test", "artifact", "progress"}:
        duplicate = db.execute(
            "SELECT 1 FROM events WHERE run=? AND kind=? AND (subject=? OR ?='screenshot') AND digest=?",
            (run, kind, subject, kind, digest),
        ).fetchone()
        if duplicate and not reason:
            return False
    db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?)",
               (run, (prior[0] or 0) + 1, kind, subject, digest, reason, now))
    return True


def finish(db, run, outcome, now, verified=False):
    row = active(db, run)
    latest = db.execute("SELECT MAX(at) FROM events WHERE run=?", (run,)).fetchone()[0]
    if outcome not in {"pass", "fail", "stopped"} or now < max(row["started"], latest or 0):
        raise ValueError("Invalid run outcome or timestamp")
    if verified and (outcome != "pass" or not all(
        db.execute("SELECT 1 FROM events WHERE run=? AND kind=?", (run, kind)).fetchone()
        for kind in ("artifact", "test")
    )):
        raise ValueError("Verification needs a passing outcome, test and artifact evidence")
    db.execute("UPDATE runs SET ended=?, outcome=?, verified=? WHERE id=?", (now, outcome, verified, run))
    db.execute("DELETE FROM reservations WHERE task=?", (row["task"],))


def meter(db, provider, instance, window, at, resets, remaining, confidence):
    keys = tuple(map(identifier, (provider, instance, window)))
    if confidence not in {"native", "unknown"}:
        raise ValueError("Only official/native observations can supply quota")
    if confidence == "unknown":
        if remaining is not None or resets is not None:
            raise ValueError("Unknown quota must omit remaining and reset")
    elif type(remaining) is not int or not 0 <= remaining <= 10000 or type(resets) is not int or at >= resets:
        raise ValueError("Expected remaining basis points and future reset")
    db.execute("INSERT INTO meters VALUES(?,?,?,?,?,?,?)",
               (*keys, at, resets, remaining, confidence))


def watchdog(db, run, now, idle_seconds, job_deadline=None):
    row = active(db, run)
    if type(idle_seconds) is not int or idle_seconds <= 0 or now < row["started"]:
        raise ValueError("Expected a positive idle interval and a clock after run start")
    last_progress = row["started"]
    failures = {}
    for event in db.execute("SELECT * FROM events WHERE run=? ORDER BY seq", (run,)):
        if event["kind"] in {"progress", "artifact"} and event["reason"] is None:
            last_progress = event["at"]
            failures.clear()
        elif event["kind"] == "failure":
            signature = event["digest"]
            failures[signature] = failures.get(signature, 0) + 1
    count = max(failures.values(), default=0)
    if count >= 3:
        return "stop-replan"
    if count == 2:
        return "change-strategy"
    if now >= last_progress + idle_seconds or (job_deadline is not None and now >= job_deadline):
        return "review-stall"
    return "continue"


def allowed(candidate, tier):
    """Use caller-declared capability; no model ranking is inferred."""
    capability = candidate.get("capability")
    return (type(capability) is int and tier <= capability <= 3
            and candidate.get("billing") == "subscription"
            and candidate.get("effort") in {"low", "medium"})


def route(db, task, tier, candidates, now, budget, reserve, ttl=900, max_age=300, reserve_slot=False):
    identifier(task)
    if (type(tier) is not int or tier not in range(4) or type(budget) is not int
            or type(reserve) is not int or not 0 < budget <= 10000 or not 0 <= reserve <= 10000):
        raise ValueError("Use tier 0..3 and quota budgets in basis points")
    if not 0 < ttl <= 3600 or not 0 < max_age <= 3600:
        raise ValueError("Expected bounded reservation and meter age")
    if db.execute("SELECT 1 FROM runs WHERE task=? AND ended IS NULL", (task,)).fetchone() or db.execute(
        "SELECT 1 FROM reservations WHERE task=? AND expires>?", (task, now)
    ).fetchone():
        return {"decision": "duplicate-task"}
    if tier == 0:
        return {"decision": "deterministic"}
    for candidate in sorted(candidates, key=lambda item: (item["cost_rank"], item["provider"],
                                                          item["instance"], item["model"], item["effort"])):
        if not allowed(candidate, tier):
            continue
        provider, instance = map(identifier, (candidate["provider"], candidate["instance"]))
        # Check the latest reading of every declared window, including unknown readings.
        windows = candidate["windows"]
        if not windows:
            continue
        total = db.execute("SELECT COALESCE(SUM(amount),0) FROM reservations "
                           "WHERE provider=? AND instance=? AND expires>?", (provider, instance, now)).fetchone()[0]
        readings = [db.execute(
            "SELECT * FROM meters WHERE provider=? AND instance=? AND window=? ORDER BY at DESC LIMIT 1",
            (provider, instance, identifier(window)),
        ).fetchone() for window in windows]
        if all(r and r["confidence"] == "native" and 0 <= now - r["at"] <= max_age
               and r["resets"] > now and r["remaining"] >= total + budget + reserve for r in readings):
            if reserve_slot:
                expires = min(now + ttl, *(r["resets"] for r in readings))
                db.execute("INSERT OR REPLACE INTO reservations VALUES(?,?,?,?,?)",
                           (task, provider, instance, expires, budget))
            return {"decision": "shadow-candidate", "provider": provider, "instance": instance,
                    "model": candidate["model"], "effort": candidate["effort"], "reserved": reserve_slot}
    return {"decision": "replan-no-eligible-quota"}


def summary(db, run):
    row = db.execute("SELECT * FROM runs WHERE id=?", (run,)).fetchone()
    if row is None:
        raise ValueError("Unknown run")
    result = dict(row)
    result["elapsed_seconds"] = None if row["ended"] is None else row["ended"] - row["started"]
    result["events"] = [dict(event) for event in db.execute(
        "SELECT kind, COUNT(*) AS count, COUNT(DISTINCT subject) AS subjects, "
        "COUNT(DISTINCT digest) AS unique_digests, SUM(reason IS NOT NULL) AS justified "
        "FROM events WHERE run=? GROUP BY kind", (run,)
    )]
    query = """SELECT m.* FROM meters m WHERE provider=? AND instance=? AND at<=?
               AND at=(SELECT MAX(n.at) FROM meters n WHERE n.provider=m.provider
               AND n.instance=m.instance AND n.window=m.window AND n.at<=?) ORDER BY window"""
    for label, boundary in (("before", row["started"]), ("after", row["ended"])):
        result[f"quota_{label}"] = [
            {**dict(meter), "age_seconds": boundary - meter["at"],
             "reset_passed": meter["resets"] is not None and boundary >= meter["resets"]}
            for meter in db.execute(query, (row["provider"], row["instance"], boundary, boundary))
        ] if boundary is not None else []
    return result
