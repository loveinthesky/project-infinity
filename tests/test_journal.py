import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(TOOLS))

from project_infinity.journal import JournalConflict, WorkJournal


class WorkJournalTests(unittest.TestCase):
    def setUp(self):
        state = tempfile.TemporaryDirectory()
        self.addCleanup(state.cleanup)
        self.path = Path(state.name) / "journal.sqlite3"
        self.journal = WorkJournal(self.path)

    def test_duplicate_reuses_original_cursor_after_progress_and_restart(self):
        self.assertEqual(self.journal.append("p", "t", "e1", {"b": 2, "a": 1}, after=0), 1)
        self.journal.append("p", "t", "e2", {}, after=1)
        reopened = WorkJournal(self.path)
        self.assertEqual(reopened.append("p", "t", "e1", {"a": 1, "b": 2}, after=0), 1)
        replay = reopened.recover("p", "t")
        self.assertEqual(replay["cursor"], 2)
        self.assertEqual([event["event_id"] for event in replay["events"]], ["e1", "e2"])

    def test_conflicts_abort_without_advancing_cursor(self):
        self.journal.append("p", "t", "e1", {"result": "pass"}, after=0)
        for event_id, payload, after in (
            ("e1", {"result": "fail"}, 0),
            ("e1", {"result": "pass"}, 1),
            ("e2", {}, 0),
            ("e2", {}, 2),
        ):
            with self.subTest(event_id=event_id, after=after), self.assertRaises(JournalConflict):
                self.journal.append("p", "t", event_id, payload, after=after)
        self.assertEqual(self.journal.recover("p", "t")["cursor"], 1)
        self.assertEqual(self.journal.append("p", "t", "e2", {}, after=1), 2)

    def test_project_and_task_isolation(self):
        for project, task in (("p1", "t1"), ("p2", "t1"), ("p1", "t2")):
            scope = (project, task)
            self.assertEqual(self.journal.append(*scope, "same-id", {}, after=0), 1)
            self.journal.checkpoint(*scope, {"label": "/".join(scope)}, through=1)
        for project, task in (("p1", "t1"), ("p2", "t1"), ("p1", "t2")):
            state = self.journal.recover(project, task)["checkpoint"]["state"]
            self.assertEqual(state["label"], f"{project}/{task}")
        self.assertEqual(
            self.journal.recover("p2", "t2"), {"checkpoint": None, "events": [], "cursor": 0}
        )

    def test_recovers_latest_checkpoint_and_ordered_delta(self):
        journal = self.journal
        journal.checkpoint("p", "t", {"next": "inspect"}, through=0)
        journal.append("p", "t", "e1", {"kind": "inspection"}, after=0)
        journal.checkpoint("p", "t", {"next": "verify"}, through=1)
        journal.append("p", "t", "e2", {"kind": "test"}, after=1)
        journal.append("p", "t", "e3", {"kind": "artifact"}, after=2)
        journal.checkpoint("p", "t", {"next": "verify"}, through=1)  # Lost response retry.
        replay = WorkJournal(self.path).recover("p", "t")
        self.assertEqual(replay["checkpoint"], {"version": 1, "cursor": 1, "state": {"next": "verify"}})
        self.assertEqual([(event["cursor"], event["payload"]["kind"]) for event in replay["events"]],
                         [(2, "test"), (3, "artifact")])
        self.assertEqual(replay["cursor"], 3)

    def test_checkpoint_rejects_stale_future_and_conflicting_state(self):
        journal = self.journal
        journal.append("p", "t", "e1", {}, after=0)
        for cursor in (0, 2):
            with self.assertRaises(JournalConflict):
                journal.checkpoint("p", "t", {}, through=cursor)
        journal.checkpoint("p", "t", {"next": "resume"}, through=1)
        with self.assertRaises(JournalConflict):
            journal.checkpoint("p", "t", {"next": "different"}, through=1)
        self.assertEqual(journal.recover("p", "t")["checkpoint"]["state"], {"next": "resume"})

    def test_interrupted_append_and_checkpoint_roll_back_before_restart(self):
        journal = self.journal
        journal.checkpoint("p", "t", {"next": "first"}, through=0)
        journal.append("p", "t", "e1", {}, after=0)
        committed = journal.recover("p", "t")
        child = """
import os
import sys
from contextlib import contextmanager

sys.path.insert(0, sys.argv[1])
import project_infinity.journal as module

journal = module.WorkJournal(sys.argv[2])
original_ledger = module.ledger

@contextmanager
def interrupt_before_commit(path):
    with original_ledger(path) as db:
        yield db
        os._exit(23)

module.ledger = interrupt_before_commit
if sys.argv[3] == 'append':
    journal.append('p', 't', 'e2', {}, after=1)
else:
    journal.checkpoint('p', 't', {'next': 'second'}, through=1)
"""
        for operation in ("append", "checkpoint"):
            with self.subTest(operation=operation):
                result = subprocess.run(
                    [sys.executable, "-B", "-c", child, str(TOOLS), str(self.path), operation],
                    capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode, 23, result.stderr)
                self.assertEqual(WorkJournal(self.path).recover("p", "t"), committed)
        reopened = WorkJournal(self.path)
        reopened.checkpoint("p", "t", {"next": "second"}, through=1)
        self.assertEqual(reopened.append("p", "t", "e2", {}, after=1), 2)
        replay = WorkJournal(self.path).recover("p", "t")
        self.assertEqual(replay["checkpoint"]["state"], {"next": "second"})
        self.assertEqual([event["event_id"] for event in replay["events"]], ["e2"])

    def test_recovery_rejects_missing_event(self):
        self.journal.append("p", "t", "e1", {}, after=0)
        self.journal.append("p", "t", "e2", {}, after=1)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM journal_events WHERE event_id='e1'")
        with self.assertRaisesRegex(JournalConflict, "Missing journal event"):
            self.journal.recover("p", "t")

    def test_rejects_unknown_checkpoint_version(self):
        self.journal.checkpoint("p", "t", {}, through=0)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE journal_checkpoints SET version=99")
        with self.assertRaisesRegex(ValueError, "Unsupported checkpoint version"):
            self.journal.recover("p", "t")
        with self.assertRaisesRegex(ValueError, "Unsupported checkpoint version"):
            self.journal.checkpoint("p", "t", {}, through=0)


if __name__ == "__main__":
    unittest.main()
