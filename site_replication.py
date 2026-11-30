"""Cross-site snapshot polling and stale reads for the designated replica site.

The front end calls configure/start_worker at startup and read_replica for its
internal replica endpoint. All cross-site requests go to the home front end;
the coordinator handles this site's two local storage nodes.
"""

from __future__ import annotations

import copy
import json
import logging
import threading
from collections.abc import Callable, Mapping
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

_POLL_INTERVAL = 1.0
_REQUEST_TIMEOUT = 1.0
_logger = logging.getLogger(__name__)


class SiteReplication:
    def __init__(
        self,
        site: str,
        sites: Mapping[str, str],
        coordinator: Any,
        home_site: Callable[[str], str],
    ) -> None:
        self.sites = dict(sites)
        self.order = tuple(sites)
        if site not in self.sites or len(self.order) < 2:
            raise ValueError("local site must be in the common site list")
        self.site = site
        self.home = self.order[(self.order.index(site) - 1) % len(self.order)]
        self.coordinator = coordinator
        self.home_site = home_site
        self.last_version: int | None = None
        self.last_error: str | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def poll_once(self) -> bool:
        """Import the assigned home's latest snapshot, including empty ones.

        An identical snapshot is still installed: the coordinator uses that
        retry to repair a missing or lagging local storage-node copy.
        """
        address = self.sites[self.home]
        request = Request(
            f"http://{address}/internal/home-snapshot",
            headers={"Accept": "application/json"},
        )
        try:
            with urlopen(request, timeout=_REQUEST_TIMEOUT) as response:
                raw = response.read(10_000_001)
            if len(raw) > 10_000_000:
                raise ValueError("home snapshot is too large")
            snapshot = json.loads(raw)
            if not isinstance(snapshot, dict) or snapshot.get("home") != self.home:
                raise ValueError("home snapshot has the wrong site")
            version = snapshot.get("version")
            if type(version) is not int or version < 0:
                raise ValueError("home snapshot has an invalid version")
            status, result = self.coordinator.install_replica_snapshot(snapshot)
            if status != 200:
                raise ValueError(f"replica import returned {status}: {result}")
        except (HTTPError, URLError, OSError, ValueError, UnicodeError) as error:
            self.last_error = f"{type(error).__name__}: {error}"
            _logger.warning("Replica poll of %s failed: %s", self.home, self.last_error)
            return False
        self.last_version = version
        self.last_error = None
        return True

    def read_replica(self, user: str, message_id: str | None) -> tuple[int, dict[str, Any]]:
        """Read only the local copy; never forward a fallback read to home."""
        home = self.home_site(user)
        if home != self.home:
            return 404, {"error": "wrong replica site", "home": home}
        status, snapshot = self.coordinator.read_replica_snapshot(home)
        if status != 200:
            return 503, {"error": "replica unavailable", "home": home, "detail": snapshot}
        mailboxes = snapshot.get("mailboxes")
        if not isinstance(mailboxes, dict):
            return 503, {"error": "invalid local replica snapshot", "home": home}
        messages = mailboxes.get(user, {})
        if not isinstance(messages, dict):
            return 503, {"error": "invalid local replica mailbox", "home": home}
        if message_id is None:
            summaries = [
                {key: message[key] for key in ("id", "from", "subject", "read")}
                for message in messages.values()
            ]
            return 200, {
                "user": user,
                "site": home,
                "messages": summaries,
                "possibly_stale": True,
            }
        message = messages.get(message_id)
        if message is None:
            return 404, {
                "error": "message not found",
                "user": user,
                "id": message_id,
                "possibly_stale": True,
            }
        return 200, dict(copy.deepcopy(message), possibly_stale=True)

    def start_worker(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="site-replication", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.poll_once()
            except Exception:
                _logger.exception("Replica worker failed; retrying")
            self._stop.wait(_POLL_INTERVAL)

    def stop_worker(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=_REQUEST_TIMEOUT + _POLL_INTERVAL + 0.2)
            self._thread = None


_instance: SiteReplication | None = None


def configure(
    site: str,
    sites: Mapping[str, str],
    coordinator: Any,
    home_site: Callable[[str], str],
) -> SiteReplication:
    global _instance
    if _instance is not None:
        _instance.stop_worker()
    _instance = SiteReplication(site, sites, coordinator, home_site)
    return _instance


def start_worker() -> None:
    if _instance is None:
        raise RuntimeError("configure site replication before starting it")
    _instance.start_worker()


def stop_worker() -> None:
    if _instance is not None:
        _instance.stop_worker()


def read_replica(user: str, message_id: str | None) -> tuple[int, dict[str, Any]]:
    if _instance is None:
        return 503, {"error": "replica unavailable", "unreachable": "site_replication"}
    return _instance.read_replica(user, message_id)
