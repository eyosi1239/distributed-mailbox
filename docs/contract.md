# Distributed mailbox team contract

Use these interfaces where our four parts connect. If a function name, endpoint, or response shape needs to change, check with the teammates who call it first. The public API follows `assignment2.md`.

## 1. Storage — Leilt and Anane

Each storage node listens on port 8001. `GET /internal/snapshot/<home>` reads a snapshot. `PUT /internal/snapshot/<home>` saves one. An empty snapshot looks like this.

```json
{"home":"eyosias","version":0,"mailboxes":{}}
```

A successful GET returns `200` with the snapshot. A successful PUT or identical retry returns `200`. An older version, or the same version with different contents, returns `409`. Compare versions only for the same home.

A fresh home starts empty at version zero. When reading another home's replica, a missing file returns `404` internally. Once the first snapshot is saved, even an empty replica returns `200`.

## 2. Mailbox operations — Anane and Eyosias

Eyosias routes the request to the home front end. For new mail, that front end generates the message ID once and sets `read` to `false`. It calls Anane's coordinator using these functions.

| Function | Successful result |
|---|---|
| `create_message(message)` | ID, recipient and home site |
| `list_mailbox(user)` | User, home site and list of message summaries |
| `get_message(user, id)` | Full message |
| `set_read(user, id, read)` | Updated message summary |
| `delete_message(user, id)` | Confirmation of deletion |

Each function returns `(status_code, response_dict)` in the public API format. An empty mailbox returns `200` with an empty messages list. A missing message returns `404`. If storage is unavailable, return `503` with JSON naming the unreachable nodes.

The front end configures the module once with `configure("anane", ["http://node-2:8001", "http://node-3:8001"])`, substituting its own site identifier. It starts `start_repair_worker()` before serving requests and stops the worker during orderly shutdown. Storage PUTs retry one time with the exact same snapshot and version after a transport or transient server failure. A mailbox change succeeds when at least one node acknowledges it; it returns `503` if neither does. Replaying a create with the same message ID and contents is idempotent and re-sends the current snapshot to repair a lagging copy. `export_home_snapshot()` and `install_replica_snapshot(snapshot)` use the same `(status_code, response_dict)` convention.

## 3. Cross-site replicas — Robel, Anane and Eyosias

Robel's worker pulls `GET /internal/home-snapshot` from the home front end. That handler calls Anane's `export_home_snapshot()` and returns the home snapshot. On the replica site, Robel calls Anane's `install_replica_snapshot(snapshot)` to save it under its original home name.

When the home front end is unreachable, Eyosias routes reads to Robel's handler on the designated replica front end. Use `GET /internal/replica/mailbox/<user>` for a listing and append `/<id>` for one message. Return the usual mailbox JSON with `"possibly_stale": true`, including on a missing-message `404`. If no usable replica exists, return `503`. Writes to an unreachable home return `503` with JSON naming the home site.

## 4. Recovery testing handoff

Anane owns the local replication code. Eyosias can take over the recovery test and shared test notes once that code is ready. Agree on the site and tester before stopping a node.

**Finish each failure run before handing the site over.** Start with both storage nodes in sync, stop one, and exercise the mailbox. Restart the stopped node and verify catch-up before stopping the other one. Check that the recovered node serves the expected messages, read flags and deletions. Restore both nodes, verify they are in sync, and record the commands, nodes, replies and recovery time.
