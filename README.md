# Project Infinity

Portable, local-first Python primitives for agent workflows. Python 3.11+;
no runtime dependencies, network requests, credentials, or provider execution.

```sh
python -m venv .venv
# POSIX: .venv/bin/python; Windows: .venv/Scripts/python
python -m pip install .
project-infinity demo
python -m unittest discover -s tests -v
```

Activate your virtual environment before the last three commands. The demo uses
fictional observations in a temporary SQLite database, removed on exit.

## Library examples

```python
from pathlib import Path
from project_infinity.journal import WorkJournal

# Create a private directory first; configure its ACL on Windows.
journal = WorkJournal(Path("private-state") / "journal.sqlite")
journal.append("example", "task", "event-1", {"status": "tested"}, after=0)
print(journal.recover("example", "task"))
```

`checkpoint(..., through=cursor)` stores caller-derived state. Recovery returns
that state plus ordered subsequent events. Identical append retries deduplicate;
conflicting IDs or predecessors fail atomically.

`ledger.meter` records caller-supplied quota observations in basis points.
`ledger.route` checks every declared window, freshness, resets, reserve and
outstanding reservations. Unknown quota fails closed. Capability (1–3) and
cost rank are caller declarations, not measured model quality or pricing.
Tier 0 selects deterministic work. Only subscription candidates at low/medium
effort are eligible. Routing returns advice and never launches work or spends.
Use `reserve_slot=True` within `ledger()` for transactional local reservations.

`handoff.packet` bounds explicit references, acceptance criteria and decisions.
It does not read files or automatically redact content.

## Limits

The `native` observation label is a caller assertion, not authentication.
No automatic quota collection, pasted-page authentication, native scheduler,
provider adapters, paid fallback, savings claims, or adoption metrics are included.
Reservations expire locally; they cannot enforce provider limits. Shared account
windows must be represented consistently by the caller. Never share accounts,
bypass quotas, or store secrets, prompts, personal data or proprietary content.
SQLite state is unencrypted; private directory permissions are your responsibility.
Use a local filesystem, not network storage. See docs/architecture.md.
