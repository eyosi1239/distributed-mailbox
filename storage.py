"""Small persistent storage service for the distributed mailbox project.

Run this on node-2 and node-3. It stores complete mailbox snapshots and
does not make placement or replication decisions; node-1's code does that.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import RLock
from typing import Any
from urllib.parse import unquote, urlparse


def empty_snapshot(home: str) -> dict[str, Any]:
    return {"home": home, "version": 0, "mailboxes": {}}


# These five functions change only the snapshot in memory. Anane's
# local_replication.py will increase the version and save the result.
def create_message(snapshot: dict[str, Any], message: dict[str, Any]) -> dict[str, Any]:
    mailbox = snapshot["mailboxes"].setdefault(message["to"], {})
    if message["id"] in mailbox:
        raise ValueError("message id already exists")
    mailbox[message["id"]] = copy.deepcopy(message)
    return copy.deepcopy(message)


def list_messages(snapshot: dict[str, Any], user: str) -> list[dict[str, Any]]:
    mailbox = snapshot["mailboxes"].get(user, {})
    return [
        {"id": message["id"], "from": message["from"], "subject": message["subject"], "read": message["read"]}
        for message in mailbox.values()
    ]


def get_message(snapshot: dict[str, Any], user: str, message_id: str) -> dict[str, Any] | None:
    message = snapshot["mailboxes"].get(user, {}).get(message_id)
    return copy.deepcopy(message) if message is not None else None


def set_read(snapshot: dict[str, Any], user: str, message_id: str, read: bool) -> dict[str, Any] | None:
    message = snapshot["mailboxes"].get(user, {}).get(message_id)
    if message is None:
        return None
    message["read"] = read
    return {"id": message["id"], "from": message["from"], "subject": message["subject"], "read": message["read"]}


def delete_message(snapshot: dict[str, Any], user: str, message_id: str) -> bool:
    mailbox = snapshot["mailboxes"].get(user, {})
    if message_id not in mailbox:
        return False
    del mailbox[message_id]
    if not mailbox:
        del snapshot["mailboxes"][user]
    return True


class SnapshotStore:
    """One node's on-disk snapshots."""

    def __init__(self, data_dir: str | Path, local_home: str) -> None:
        self.data_dir = Path(data_dir)
        self.local_home = local_home
        self.lock = RLock()

    def _path(self, home: str) -> Path:
        # Home names are site identifiers such as leilt or eyosias.
        if not home or "/" in home or "\\" in home or home in {".", ".."}:
            raise ValueError("invalid home name")
        return self.data_dir / f"{home}.json"

    def get(self, home: str) -> dict[str, Any] | None:
        """Return None only when a remote replica has never been copied here."""
        with self.lock:
            path = self._path(home)
            if not path.exists():
                # Each node always has an empty mailbox for its own site's home.
                # A different home's missing file means its replica has not synced.
                return empty_snapshot(home) if home == self.local_home else None
            with path.open(encoding="utf-8") as source:
                return json.load(source)

    def put(self, home: str, incoming: dict[str, Any]) -> tuple[int, dict[str, str]]:
        """Save newer data; allow an exact retry; reject stale/conflicting data."""
        if (
            not isinstance(incoming, dict)
            or incoming.get("home") != home
            or not isinstance(incoming.get("version"), int)
            or incoming["version"] < 0
            or not isinstance(incoming.get("mailboxes"), dict)
        ):
            raise ValueError("invalid snapshot")

        with self.lock:
            current = self.get(home)
            if current is not None:
                if incoming["version"] < current["version"]:
                    return 409, {"error": "older snapshot"}
                if incoming["version"] == current["version"]:
                    if incoming == current:
                        return 200, {"status": "already stored"}
                    return 409, {"error": "different snapshot at same version"}

            self.data_dir.mkdir(parents=True, exist_ok=True)
            destination = self._path(home)
            # The temporary file is in the same folder, so os.replace is atomic.
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.data_dir, delete=False, suffix=".tmp"
            ) as temporary:
                json.dump(incoming, temporary, sort_keys=True)
                temporary.flush()
                os.fsync(temporary.fileno())
                temporary_name = temporary.name
            try:
                os.replace(temporary_name, destination)
            finally:
                if os.path.exists(temporary_name):
                    os.unlink(temporary_name)
            return 200, {"status": "stored"}


class StorageHandler(BaseHTTPRequestHandler):
    store: SnapshotStore

    def log_message(self, format: str, *args: Any) -> None:
        print(f"{self.client_address[0]} - {format % args}")

    def _home(self) -> str | None:
        path = urlparse(self.path).path
        prefix = "/internal/snapshot/"
        if not path.startswith(prefix):
            return None
        home = unquote(path[len(prefix) :])
        return home if home and "/" not in home else None

    def _send_json(self, status: int, body: dict[str, Any]) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        home = self._home()
        if home is None:
            self._send_json(404, {"error": "unknown endpoint"})
            return
        try:
            snapshot = self.store.get(home)
            if snapshot is None:
                self._send_json(404, {"error": "snapshot not found"})
            else:
                self._send_json(200, snapshot)
        except (OSError, ValueError, json.JSONDecodeError) as error:
            self._send_json(500, {"error": str(error)})

    def do_PUT(self) -> None:
        home = self._home()
        if home is None:
            self._send_json(404, {"error": "unknown endpoint"})
            return
        try:
            length = int(self.headers["Content-Length"])
            if length < 0 or length > 10_000_000:
                raise ValueError("invalid Content-Length")
            snapshot = json.loads(self.rfile.read(length).decode("utf-8"))
            status, response = self.store.put(home, snapshot)
            self._send_json(status, response)
        except (KeyError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as error:
            self._send_json(400, {"error": str(error)})
        except OSError as error:
            self._send_json(500, {"error": str(error)})


def main() -> None:
    parser = argparse.ArgumentParser(description="Distributed mailbox snapshot storage")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", default=8001, type=int)
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--local-home", required=True, help="this site's name, for example leilt")
    args = parser.parse_args()

    StorageHandler.store = SnapshotStore(args.data_dir, args.local_home)
    server = ThreadingHTTPServer((args.host, args.port), StorageHandler)
    print(f"storage listening on {args.host}:{args.port}, data in {Path(args.data_dir).resolve()}")
    server.serve_forever()


if __name__ == "__main__":
    main()
