"""Local two-node snapshot replication and mailbox operations."""

from __future__ import annotations

import copy
import json
import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


_REQUEST_TIMEOUT = 0.5
_REPAIR_INTERVAL = 1.0
_PUT_ATTEMPTS = 2
_SUMMARY_FIELDS = ("id", "from", "subject", "read")
_MESSAGE_FIELDS = ("id", "from", "to", "subject", "body", "read")
_logger = logging.getLogger(__name__)


class SnapshotConflict(Exception):
    """Raised when storage nodes disagree at the same snapshot version."""


class StorageResponseError(Exception):
    """Raised when a storage node returns an unusable response."""


def _validate_snapshot(snapshot: Any, expected_home: str) -> dict[str, Any]:
    if not isinstance(snapshot, dict):
        raise ValueError("snapshot must be a JSON object")
    if snapshot.get("home") != expected_home:
        raise ValueError("snapshot home does not match the requested home")
    version = snapshot.get("version")
    mailboxes = snapshot.get("mailboxes")
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError("snapshot version must be a non-negative integer")
    if not isinstance(mailboxes, dict):
        raise ValueError("snapshot mailboxes must be an object")

    for user, mailbox in mailboxes.items():
        if not isinstance(user, str) or not isinstance(mailbox, dict):
            raise ValueError("mailboxes must map usernames to message objects")
        for message_id, message in mailbox.items():
            if not isinstance(message_id, str) or not isinstance(message, dict):
                raise ValueError("messages must map ids to message objects")
            if any(field not in message for field in _MESSAGE_FIELDS):
                raise ValueError("message is missing a required field")
            if message["id"] != message_id or message["to"] != user:
                raise ValueError("message id or recipient does not match its mailbox")
            if any(not isinstance(message[field], str) for field in _MESSAGE_FIELDS[:-1]):
                raise ValueError("message text fields must be strings")
            if not isinstance(message["read"], bool):
                raise ValueError("message read flag must be a boolean")
    return copy.deepcopy(snapshot)


class LocalReplication:
    """Coordinates versioned mailbox snapshots on two local storage nodes."""

    def __init__(
        self,
        site: str,
        storage_nodes: list[str] | tuple[str, str],
        request_timeout: float = _REQUEST_TIMEOUT,
    ) -> None:
        if not site:
            raise ValueError("site must not be empty")
        if len(storage_nodes) != 2 or any(not node for node in storage_nodes):
            raise ValueError("exactly two storage node base URLs are required")
        if request_timeout <= 0:
            raise ValueError("request_timeout must be positive")
        self.site = site
        self.storage_nodes = tuple(node.rstrip("/") for node in storage_nodes)
        self.request_timeout = request_timeout
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._repair_thread: threading.Thread | None = None

    def _request(
        self, node: str, method: str, home: str, snapshot: dict[str, Any] | None = None
    ) -> tuple[int, Any]:
        url = node + "/internal/snapshot/" + quote(home, safe="")
        data = None if snapshot is None else json.dumps(snapshot).encode("utf-8")
        request = Request(
            url,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=self.request_timeout) as response:
                raw = response.read()
                status = response.status
        except HTTPError as error:
            status, raw = error.code, error.read()
            error.close()
        except (URLError, TimeoutError, OSError, HTTPException) as error:
            raise StorageResponseError(str(error)) from error

        if status == 404 or not raw:
            return status, None
        try:
            return status, json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            if status >= 400:
                return status, None
            raise StorageResponseError("storage returned invalid JSON") from error

    def _get_one(self, node: str, home: str) -> tuple[str, dict[str, Any] | None, str | None]:
        try:
            status, payload = self._request(node, "GET", home)
        except StorageResponseError as error:
            return node, None, str(error)
        if status == 404:
            return node, None, None
        if status != 200:
            return node, None, "storage returned HTTP {}".format(status)
        try:
            return node, _validate_snapshot(payload, home), None
        except ValueError as error:
            return node, None, str(error)

    def _read_replicas(
        self, home: str
    ) -> tuple[dict[str, Any] | None, list[str], list[str], list[str]]:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda node: self._get_one(node, home), self.storage_nodes))

        snapshots = [snapshot for _, snapshot, error in results if snapshot is not None and error is None]
        errors = [node for node, _, error in results if error is not None]
        missing = [node for node, snapshot, error in results if snapshot is None and error is None]
        if snapshots:
            highest = max(snapshot["version"] for snapshot in snapshots)
            newest = [snapshot for snapshot in snapshots if snapshot["version"] == highest]
            canonical = json.dumps(newest[0], sort_keys=True, separators=(",", ":"))
            if any(
                json.dumps(snapshot, sort_keys=True, separators=(",", ":")) != canonical
                for snapshot in newest[1:]
            ):
                raise SnapshotConflict(
                    "storage nodes have different contents at version {}".format(highest)
                )
            stale = [
                node
                for node, snapshot, error in results
                if snapshot is None or error is not None or snapshot["version"] < highest
            ]
            return newest[0], errors, missing, stale
        if len(missing) == len(self.storage_nodes) and home == self.site:
            return {"home": home, "version": 0, "mailboxes": {}}, errors, missing, missing
        return None, errors, missing, []

    @staticmethod
    def _unavailable(nodes: list[str], detail: str = "storage unavailable") -> dict[str, Any]:
        return {"error": detail, "unreachable_nodes": nodes}

    def _put_one(
        self, node: str, home: str, snapshot: dict[str, Any]
    ) -> tuple[str, int | None, str | None]:
        last_status: int | None = None
        last_error: str | None = None
        for _ in range(_PUT_ATTEMPTS):
            try:
                status, _ = self._request(node, "PUT", home, snapshot)
            except StorageResponseError as error:
                last_status = None
                last_error = str(error)
                continue
            if status == 200:
                return node, status, None
            last_status = status
            last_error = "storage returned HTTP {}".format(status)
            if status < 500 and status != 408:
                break
        return node, last_status, last_error

    def _write_snapshot(
        self, snapshot: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(
                    lambda node: self._put_one(node, snapshot["home"], snapshot),
                    self.storage_nodes,
                )
            )
        successful = [node for node, status, _ in results if status == 200]
        failures = [(node, status, detail) for node, status, detail in results if status != 200]
        conflicts = [node for node, status, _ in failures if status == 409]
        if conflicts:
            return 409, {
                "error": "storage snapshot conflict",
                "conflicting_nodes": conflicts,
            }
        if not successful:
            unavailable = [node for node, _, _ in failures]
            return 503, self._unavailable(unavailable)
        return 200, {
            "stored_on": successful,
            "unavailable_nodes": [node for node, _, _ in failures],
        }

    def _current_snapshot(
        self, home: str
    ) -> tuple[dict[str, Any] | None, list[str], list[str], list[str]]:
        try:
            return self._read_replicas(home)
        except SnapshotConflict:
            raise

    def _load_snapshot(
        self, home: str
    ) -> tuple[dict[str, Any] | None, tuple[int, dict[str, Any]] | None]:
        try:
            snapshot, errors, missing, _ = self._current_snapshot(home)
        except SnapshotConflict as error:
            return None, (409, {"error": "storage snapshot conflict", "detail": str(error)})
        if snapshot is not None:
            return snapshot, None
        failed = errors + missing
        return None, (503, self._unavailable(failed))

    def _commit(
        self, snapshot: dict[str, Any], result: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        snapshot["version"] += 1
        status, stored = self._write_snapshot(snapshot)
        if status != 200:
            return status, stored
        result["site"] = self.site
        return 200, result

    def create_message(self, message: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if not isinstance(message, dict) or any(
            field not in message for field in ("id", "from", "to", "subject", "body")
        ):
            return 400, {"error": "message requires id, from, to, subject and body"}
        if not all(isinstance(message[field], str) for field in ("id", "from", "to", "subject", "body")):
            return 400, {"error": "message fields must be strings"}
        if not message["id"] or not message["to"]:
            return 400, {"error": "message id and recipient must not be empty"}
        with self._lock:
            snapshot, error = self._load_snapshot(self.site)
            if error is not None:
                return error
            assert snapshot is not None
            mailbox = snapshot["mailboxes"].setdefault(message["to"], {})
            if message["id"] in mailbox:
                existing = mailbox[message["id"]]
                expected = dict(message, read=False)
                if existing == expected:
                    status, stored = self._write_snapshot(snapshot)
                    if status != 200:
                        return status, stored
                    return 200, {
                        "id": message["id"],
                        "to": message["to"],
                        "site": self.site,
                    }
                return 409, {"error": "message id already exists with different contents"}
            mailbox[message["id"]] = dict(message, read=False)
            return self._commit(
                snapshot, {"id": message["id"], "to": message["to"]}
            )

    def list_mailbox(self, user: str) -> tuple[int, dict[str, Any]]:
        with self._lock:
            snapshot, error = self._load_snapshot(self.site)
            if error is not None:
                return error
            assert snapshot is not None
            mailbox = snapshot["mailboxes"].get(user, {})
            messages = [
                {field: message[field] for field in _SUMMARY_FIELDS}
                for message in mailbox.values()
            ]
            return 200, {"user": user, "site": self.site, "messages": messages}

    def get_message(self, user: str, message_id: str) -> tuple[int, dict[str, Any]]:
        with self._lock:
            snapshot, error = self._load_snapshot(self.site)
            if error is not None:
                return error
            assert snapshot is not None
            message = snapshot["mailboxes"].get(user, {}).get(message_id)
            if message is None:
                return 404, {"error": "message not found", "user": user, "id": message_id}
            return 200, copy.deepcopy(message)

    def set_read(
        self, user: str, message_id: str, read: bool
    ) -> tuple[int, dict[str, Any]]:
        if not isinstance(read, bool):
            return 400, {"error": "read must be a boolean"}
        with self._lock:
            snapshot, error = self._load_snapshot(self.site)
            if error is not None:
                return error
            assert snapshot is not None
            message = snapshot["mailboxes"].get(user, {}).get(message_id)
            if message is None:
                return 404, {"error": "message not found", "user": user, "id": message_id}
            message["read"] = read
            summary = {field: message[field] for field in _SUMMARY_FIELDS}
            return self._commit(snapshot, summary)

    def delete_message(self, user: str, message_id: str) -> tuple[int, dict[str, Any]]:
        with self._lock:
            snapshot, error = self._load_snapshot(self.site)
            if error is not None:
                return error
            assert snapshot is not None
            mailbox = snapshot["mailboxes"].get(user, {})
            if message_id not in mailbox:
                return 404, {"error": "message not found", "user": user, "id": message_id}
            del mailbox[message_id]
            if not mailbox:
                del snapshot["mailboxes"][user]
            return self._commit(
                snapshot,
                {"user": user, "id": message_id, "deleted": True},
            )

    def export_home_snapshot(self) -> tuple[int, dict[str, Any]]:
        with self._lock:
            try:
                snapshot, errors, missing, _ = self._current_snapshot(self.site)
            except SnapshotConflict as error:
                return 409, {"error": "storage snapshot conflict", "detail": str(error)}
            if snapshot is None:
                return 503, self._unavailable(errors + missing)
            return 200, copy.deepcopy(snapshot)

    def read_replica_snapshot(self, home: str) -> tuple[int, dict[str, Any]]:
        """Read a copied home from local storage without contacting that home."""
        if home == self.site:
            return 400, {"error": "own home is not a remote replica"}
        with self._lock:
            snapshot, error = self._load_snapshot(home)
            if error is not None:
                return 503, {"error": "replica unavailable", "home": home, "detail": error[1]}
            assert snapshot is not None
            return 200, copy.deepcopy(snapshot)

    def install_replica_snapshot(
        self, snapshot: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("home"), str):
            return 400, {"error": "snapshot requires a home"}
        try:
            incoming = _validate_snapshot(snapshot, snapshot["home"])
        except ValueError as error:
            return 400, {"error": str(error)}
        with self._lock:
            home = incoming["home"]
            try:
                current, errors, missing, _ = self._current_snapshot(home)
            except SnapshotConflict as error:
                return 409, {"error": "storage snapshot conflict", "detail": str(error)}

            if current is not None:
                if incoming["version"] < current["version"]:
                    return 409, {"error": "older snapshot rejected"}
                if incoming["version"] == current["version"]:
                    if incoming != current:
                        return 409, {"error": "different contents at the same version"}
                    # Repair any missing or stale storage copy on an identical retry.
                    status, result = self._write_snapshot(incoming)
                    if status != 200:
                        return status, result
                    return 200, {"home": home, "version": incoming["version"]}
            elif errors and not missing:
                return 503, self._unavailable(errors)

            status, result = self._write_snapshot(incoming)
            if status != 200:
                return status, result
            return 200, {"home": home, "version": incoming["version"]}

    def repair_once(self) -> None:
        with self._lock:
            try:
                snapshot, errors, missing, stale = self._current_snapshot(self.site)
            except SnapshotConflict as error:
                _logger.error("Cannot repair local snapshot: %s", error)
                return
            if snapshot is None:
                _logger.warning(
                    "Cannot repair local snapshot; unavailable nodes: %s",
                    errors + missing,
                )
                return
            should_repair = bool(errors or missing or stale)
            if not should_repair:
                return
            status, result = self._write_snapshot(snapshot)
            if status != 200:
                _logger.warning("Local snapshot repair failed: %s", result)

    def start_repair_worker(self) -> None:
        with self._lock:
            if self._repair_thread is not None and self._repair_thread.is_alive():
                return
            self._stop_event.clear()
            self._repair_thread = threading.Thread(
                target=self._repair_loop,
                name="local-replication-repair",
                daemon=True,
            )
            self._repair_thread.start()

    def stop_repair_worker(self) -> None:
        self._stop_event.set()
        thread = self._repair_thread
        if thread is not None:
            thread.join(timeout=self.request_timeout * 3)
            if thread.is_alive():
                raise RuntimeError("local replication repair worker did not stop")
            self._repair_thread = None

    def _repair_loop(self) -> None:
        while not self._stop_event.is_set():
            self.repair_once()
            self._stop_event.wait(_REPAIR_INTERVAL)


_coordinator: LocalReplication | None = None
_configuration_lock = threading.RLock()


def configure(site: str, storage_nodes: list[str] | tuple[str, str]) -> LocalReplication:
    """Configure module-level mailbox functions before serving requests."""
    global _coordinator
    coordinator = LocalReplication(site, storage_nodes)
    with _configuration_lock:
        if _coordinator is not None:
            _coordinator.stop_repair_worker()
        _coordinator = coordinator
    return coordinator


def _get_coordinator() -> LocalReplication:
    with _configuration_lock:
        if _coordinator is None:
            nodes = [
                value.strip()
                for value in os.environ.get("STORAGE_NODES", "").split(",")
                if value.strip()
            ]
            site = os.environ.get("MAILBOX_SITE", "anane")
            if len(nodes) != 2:
                raise RuntimeError(
                    "configure local replication or set STORAGE_NODES to two storage base URLs"
                )
            return configure(site, nodes)
        return _coordinator


def start_repair_worker() -> None:
    _get_coordinator().start_repair_worker()


def stop_repair_worker() -> None:
    if _coordinator is not None:
        _coordinator.stop_repair_worker()


def create_message(message: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().create_message(message)


def list_mailbox(user: str) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().list_mailbox(user)


def get_message(user: str, message_id: str) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().get_message(user, message_id)


def set_read(user: str, message_id: str, read: bool) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().set_read(user, message_id, read)


def delete_message(user: str, message_id: str) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().delete_message(user, message_id)


def export_home_snapshot() -> tuple[int, dict[str, Any]]:
    return _get_coordinator().export_home_snapshot()


def read_replica_snapshot(home: str) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().read_replica_snapshot(home)


def install_replica_snapshot(snapshot: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    return _get_coordinator().install_replica_snapshot(snapshot)
