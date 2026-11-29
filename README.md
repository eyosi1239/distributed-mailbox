Distributed Mailbox
CS 415 — Assignment 2 | Fall 2026 | Group 2

A distributed mailbox service built in Python across four sites, with request routing, persistent storage, replication, and fault tolerance.
Team
Member	Front-end address
Leilt Bereda	10.100.2.3:8000
Eyosias Tesfaye	10.100.2.18:8000
Anane Tadesse	10.100.2.17:8000
Robel Solomon Gizaw	10.100.2.8:8000


Documentation
- [Team contract](docs/contract.md)

### Running the front end

On your node-1, run `python3.13 src/frontend.py --site eyosias`, substituting your
site identifier (`leilt`, `eyosias`, `anane`, or `robel`). In another
terminal run `curl http://localhost:8000/status`. The storage booleans report
whether each local node accepts TCP connections on port 8001.

Live home operations require the coordinator functions in
`src/local_replication.py` described in [contract.md](docs/contract.md). The snapshot
export handler expects the same (HTTP status, JSON object) return convention.
The replica handler calls `site_replication.read_replica(user, message_id)`,
passing `None` for a listing and expecting the same return convention.
Until those modules are available, their endpoints return JSON with status 503.
