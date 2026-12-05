import argparse
import json
import tempfile
from pathlib import Path
from .journal import WorkJournal
from .ledger import ledger, meter, route
from .handoff import packet

def main():
    parser = argparse.ArgumentParser(description="Local-only agent workflow demo")
    parser.add_argument("command", choices=["demo"])
    parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "demo.sqlite"
        journal = WorkJournal(path)
        journal.append("example", "inspect", "event-1", {"result": "synthetic"}, after=0)
        journal.append("example", "inspect", "event-1", {"result": "synthetic"}, after=0)
        with ledger(path) as db:
            meter(db, "fictional", "sandbox", "week", 100, 1000, 8000, "native")
            decision = route(db, "inspect", 1, [dict(provider="fictional", instance="sandbox",
                model="example-small", capability=1, effort="low", billing="subscription",
                windows=["week"], cost_rank=1)], 101, 100, 1000)
        print(json.dumps(dict(synthetic=True, decision=decision, replay=journal.recover("example", "inspect"),
            handoff=packet("reviewer", "Inspect fixture", ["Tests pass"], ["tests/test_journal.py"])), indent=2))

if __name__ == "__main__":
    main()
