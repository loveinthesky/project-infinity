# Architecture

`ledger` owns SQLite transactions, observations and reservations. `journal` adds per-project/task ordered events and checkpoints. `handoff` creates bounded JSON packets. The CLI composes these in temporary storage. No background processes or network clients exist. Journal writes use BEGIN IMMEDIATE; optimistic cursor checks reject stale writers. Callers derive checkpoint state and sanitize every record.

## License inventory

Runtime uses Python standard library only. Owner-authorized code adapted from owner-authored workflow primitives; no source repository history or third-party source is included. Build tooling: setuptools (MIT); CI uses GitHub checkout/setup-python actions (MIT). These tools are not bundled in the package.
