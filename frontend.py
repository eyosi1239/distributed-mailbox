"""Group 2 mailbox front end. Start with python3.13 frontend.py --site eyosias."""

import argparse
import hashlib
import http.client
import importlib
import json
import logging
import socket
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

SITES = {
    "leilt": "10.100.2.3:8000",
    "eyosias": "10.100.2.18:8000",
    "anane": "10.100.2.17:8000",
    "robel": "10.100.2.8:8000",
}
SITE_ORDER = tuple(SITES)
STORAGE = {"node-2": "node-2:8001", "node-3": "node-3:8001"}


def home_site(user):
    digest = hashlib.sha256(user.encode("utf-8")).digest()
    return SITE_ORDER[int.from_bytes(digest, "big") % len(SITE_ORDER)]


def replica_site(home):
    return SITE_ORDER[(SITE_ORDER.index(home) + 1) % len(SITE_ORDER)]


def request_json(address, method, path, body=None, timeout=1.8):
    connection = http.client.HTTPConnection(address, timeout=timeout)
    data = json.dumps(body).encode() if body is not None else None
    try:
        connection.request(method, path, data, {
            "Content-Type": "application/json", "X-Mailbox-Forwarded": "1",
        })
        response = connection.getresponse()
        try:
            reply = json.loads(response.read())
        except (ValueError, UnicodeError):
            return 502, {"error": "invalid JSON from upstream", "address": address}
        return response.status, reply
    finally:
        connection.close()


def probe(address, frontend):
    try:
        if frontend:
            status, _ = request_json(address, "GET", "/internal/health", timeout=0.6)
            return status == 200
        host, port = address.rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=1):
            return True
    except (OSError, http.client.HTTPException, ValueError):
        return False


def optional_module(name):
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as error:
        if error.name != name:
            raise
        return None


def unavailable(name):
    return 503, {"error": "unavailable", "unreachable": name}


class Mailbox:
    def __init__(self, site, coordinator=None, replicas=None):
        self.site = site
        self.coordinator = coordinator
        self.replicas = replicas

    def status(self):
        with ThreadPoolExecutor(max_workers=5) as pool:
            peers = {s: pool.submit(probe, addr, True) for s, addr in SITES.items()
                     if s != self.site}
            nodes = {n: pool.submit(probe, addr, False) for n, addr in STORAGE.items()}
            sites = {s: result.result() for s, result in peers.items()}
            sites[self.site] = True
            return 200, {"site": self.site, "sites": sites,
                         "storage": {n: result.result() for n, result in nodes.items()}}

    def replica_read(self, user, message_id):
        if self.replicas is None:
            return unavailable("site_replication")
        status, result = self.replicas.read_replica(user, message_id)
        if status in (200, 404):
            result = dict(result, possibly_stale=True)
        return status, result

    def route(self, method, path, body, forwarded=False):
        if method == "GET":
            if path == "/internal/health":
                return 200, {"site": self.site}
            if path == "/status":
                return self.status()
            if path == "/internal/home-snapshot":
                if self.coordinator is None:
                    return unavailable("local_replication")
                return self.coordinator.export_home_snapshot()

        replica = path.startswith("/internal/replica/")
        mailbox_path = path[len("/internal/replica"):] if replica else path
        parts = mailbox_path.split("/")
        message_id = None
        if method == "POST" and path == "/mail":
            fields = ("from", "to", "subject", "body")
            if not all(isinstance(body.get(k), str) for k in fields) or not (
                    body["from"] and body["to"]):
                return 400, {"error": "expected from, to, subject and body"}
            user = body["to"]
        elif (len(parts) in (3, 4) and parts[:2] == ["", "mailbox"]
              and all(parts[2:])):
            user = unquote(parts[2], errors="strict")
            if len(parts) == 4:
                message_id = unquote(parts[3], errors="strict")
            allowed = ("GET", "PUT", "DELETE") if message_id and not replica else ("GET",)
            if method not in allowed:
                return 405, {"error": "method not allowed"}
            if method == "PUT" and not isinstance(body.get("read"), bool):
                return 400, {"error": "read must be true or false"}
        else:
            return 404, {"error": "unknown endpoint"}

        home = home_site(user)
        if replica:
            if replica_site(home) != self.site:
                return 404, {"error": "wrong replica site"}
            return self.replica_read(user, message_id)

        if home != self.site:
            if forwarded:
                return 503, {"error": "site placement mismatch", "home": home}
            try:
                return request_json(SITES[home], method, path, body)
            except (OSError, http.client.HTTPException):
                if method != "GET":
                    return unavailable(home)
            backup = replica_site(home)
            if backup == self.site:
                return self.replica_read(user, message_id)
            try:
                return request_json(SITES[backup], "GET", "/internal/replica" + path, timeout=0.9)
            except (OSError, http.client.HTTPException):
                return unavailable([home, backup])

        if self.coordinator is None:
            return unavailable("local_replication")
        if method == "POST":
            message = {key: body[key] for key in fields}
            message.update(id=str(uuid.uuid4()), read=False)
            return self.coordinator.create_message(message)
        if method == "PUT":
            return self.coordinator.set_read(user, message_id, body["read"])
        if method == "DELETE":
            return self.coordinator.delete_message(user, message_id)
        if message_id is None:
            return self.coordinator.list_mailbox(user)
        return self.coordinator.get_message(user, message_id)


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        try:
            body = None
            if self.command in ("POST", "PUT"):
                length = int(self.headers.get("Content-Length", 0))
                if length <= 0:
                    raise ValueError("missing body")
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError("expected a JSON object")
            status, result = self.server.mailbox.route(
                self.command, urlsplit(self.path).path, body,
                self.headers.get("X-Mailbox-Forwarded") == "1")
        except (ValueError, UnicodeError):
            status, result = 400, {"error": "invalid request encoding or JSON"}
        except Exception:
            logging.exception("Mailbox request failed")
            status, result = 500, {"error": "internal server error"}
        data = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = do_DELETE = handle_request


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", required=True, choices=SITE_ORDER)
    args = parser.parse_args()
    coordinator = optional_module("local_replication")
    if coordinator is not None:
        coordinator.configure(
            args.site,
            ["http://" + address for address in STORAGE.values()],
        )
        coordinator.start_repair_worker()
    replicas = optional_module("site_replication")
    if replicas is not None and coordinator is not None:
        replicas.configure(args.site, SITES, coordinator, home_site)
        replicas.start_worker()
    mailbox = Mailbox(args.site, coordinator, replicas)
    try:
        with ThreadingHTTPServer(("", 8000), Handler) as server:
            server.mailbox = mailbox
            server.serve_forever()
    finally:
        if replicas is not None and coordinator is not None:
            replicas.stop_worker()
        if coordinator is not None:
            coordinator.stop_repair_worker()
