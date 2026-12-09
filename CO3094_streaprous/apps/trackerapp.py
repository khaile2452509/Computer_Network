"""Tracker webapp: peers register their UDP address and fetch the list of online peers.

Several tracker processes run behind the proxy (round-robin). They keep no state in memory:
everything lives in one SQLite file, so any tracker can answer any request.
"""
from __future__ import annotations

from contextlib import closing
import ipaddress
import json
from pathlib import Path
import secrets
import sqlite3
import time

from daemon import StreapRous
from security import verify_token

DB_PATH = Path(__file__).resolve().parent.parent / "db" / "tracker.db"
PEER_TIMEOUT = 30.0
MAX_CLIENTS = 20
REASONS = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 503: "Service Unavailable"}

app = StreapRous()


def reply(status: int, data: dict) -> tuple:
    return status, REASONS[status], json.dumps(data).encode("utf-8"), {}


def database() -> sqlite3.Connection:
    """Open the shared database and forget peers that stopped sending /submit-info."""
    DB_PATH.parent.mkdir(exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=5, isolation_level=None)
    db.execute("CREATE TABLE IF NOT EXISTS peers (username TEXT PRIMARY KEY, session TEXT,"
               " ip TEXT, port INTEGER, away INTEGER, last_seen REAL)")
    db.execute("DELETE FROM peers WHERE last_seen < ?", (time.time() - PEER_TIMEOUT,))
    return db


def peer_list(db: sqlite3.Connection) -> dict:
    """users: who to show as online. peers: where to reach every logged-in peer, away included."""
    rows = db.execute("SELECT username, ip, port, away FROM peers ORDER BY username").fetchall()
    return {"users": [name for name, _, _, away in rows if not away],
            "peers": {name: [ip, port] for name, ip, port, _ in rows}}


def peer_address(fields: dict) -> tuple[str, int]:
    ip, port = fields["ip"], fields["port"]
    ipaddress.ip_address(ip)
    if not isinstance(port, int) or not 0 < port < 65536:
        raise ValueError(f"invalid port {port!r}")
    return ip, port


def api(path: str, method: str, auth: bool = True):
    """Register a JSON route. With auth, the peer must send 'Authorization: Bearer <session>'."""
    def register(func):
        def handler(headers, body):
            try:
                fields = json.loads(body) if body else {}
                with closing(database()) as db:
                    if not auth:
                        return func(db, fields)
                    session = headers.get("authorization", "").removeprefix("Bearer ")
                    row = db.execute("SELECT username FROM peers WHERE session = ?", (session,)).fetchone()
                    if row is None:
                        return reply(401, {"error": "Please log in"})
                    return func(db, fields, row[0])
            except (ValueError, KeyError, TypeError, AttributeError) as e:
                return reply(400, {"error": f"Invalid request: {e}"})
            except sqlite3.Error as e:
                return reply(503, {"error": f"Database busy: {e}"})
        app.route(path, methods=[method])(handler)
        return func
    return register


@api("/login", "POST", auth=False)
def login(db, fields):
    """Check the password and register the peer's UDP address. A new login replaces an old one."""
    username, password = fields["username"], fields["token"]
    if not isinstance(username, str) or not isinstance(password, str) or not verify_token(username, password):
        return reply(401, {"error": "INVALID_CREDENTIALS"})
    ip, port = peer_address(fields)
    others = db.execute("SELECT COUNT(*) FROM peers WHERE username != ?", (username,)).fetchone()[0]
    if others >= MAX_CLIENTS:
        return reply(403, {"error": "SERVER_FULL"})

    session = secrets.token_hex(16)
    db.execute("INSERT OR REPLACE INTO peers VALUES (?, ?, ?, ?, 0, ?)", (username, session, ip, port, time.time()))
    print(f"[Tracker] {username} registered at {ip}:{port}")
    return reply(200, {"session": session, **peer_list(db)})


@api("/submit-info", "POST")
def submit_info(db, fields, username):
    """Heartbeat: refresh the peer's address and online/away state, and return the peer list."""
    ip, port = peer_address(fields)
    away = 0 if fields.get("online", True) else 1
    db.execute("UPDATE peers SET ip = ?, port = ?, away = ?, last_seen = ? WHERE username = ?",
               (ip, port, away, time.time(), username))
    return reply(200, peer_list(db))


@api("/get-list", "GET")
def get_list(db, fields, username):
    return reply(200, peer_list(db))


@api("/logout", "POST")
def logout(db, fields, username):
    db.execute("DELETE FROM peers WHERE username = ?", (username,))
    print(f"[Tracker] {username} logged out")
    return reply(200, {"status": "OK"})


def create_trackerapp(ip, port):
    app.prepare_address(ip, port)
    app.run()
