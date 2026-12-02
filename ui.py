from __future__ import annotations

import argparse
import asyncio
import atexit
import hmac
from http.cookies import CookieError, SimpleCookie
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import types

from client import CollaborationClient
from log_file import start_log_file
sys.path.insert(0, str(Path(__file__).resolve().parent / "CO3094_streaprous"))
try:
    import netifaces
except ImportError:
    sys.modules["netifaces"] = types.ModuleType("netifaces")

from daemon import StreapRous
from daemon.backend import run_backend_reliable
from streaprous_socket.streaprous_raw_connection import create_raw_socket

CALL_TIMEOUT = 15.0
BROWSER_TIMEOUT = 90.0
WATCH_INTERVAL = 5.0
MAX_HISTORY = 100
REASONS = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 409: "Conflict",
           500: "Internal Server Error", 503: "Service Unavailable"}


def reply(status: int, data: dict, cookies: dict | None = None) -> tuple:
    return status, REASONS[status], json.dumps(data).encode("utf-8"), cookies or {}


class WebGateway:
    def __init__(self, server_address: tuple[str, int], download_dir: Path, http_port: int) -> None:
        self.server_address = server_address
        self.download_dir = download_dir
        self.cookie_name = f"session_{http_port}"
        self.credentials: tuple[str, str] | None = None
        self.client: CollaborationClient | None = None
        self.session_token: str | None = None
        self.login_lock = threading.Lock()
        self.history: list[dict] = []
        self.delivered_count = 0
        self.transfers: list[dict] = []

        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

        self.app = StreapRous()
        self.app.route("/api/login", methods=["POST"])(self.handle(self.login, auth=False))
        self.app.route("/api/logout", methods=["POST"])(self.handle(self.logout))
        self.app.route("/api/state", methods=["GET"])(self.handle(self.state))
        self.app.route("/api/message", methods=["POST"])(self.handle(self.send_message))
        self.app.route("/api/send-file", methods=["POST"])(self.handle(self.send_file))

        self.last_poll = time.monotonic()
        self.away = False
        threading.Thread(target=self.watch_browser, daemon=True).start()

    def call(self, coroutine):
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop).result(CALL_TIMEOUT)

    def handle(self, route, auth: bool = True):
        def handler(headers, body):
            if auth and not self.is_authorized(headers):
                return reply(401, {"error": "Please log in"})
            try:
                fields = json.loads(body) if body else {}
                if not isinstance(fields, dict):
                    raise ValueError("Body must be a JSON object")
                return route(fields)
            except PermissionError as e:
                return reply(401, {"error": str(e)})
            except ConnectionError as e:
                return reply(503, {"error": str(e)})
            except (ValueError, KeyError, TypeError) as e:
                return reply(400, {"error": f"Invalid request: {e}"})
            except Exception as e:
                print(f"[Gateway] {route.__name__} failed: {e}")
                return reply(500, {"error": "Internal error"})
        return handler

    def is_authorized(self, headers: dict) -> bool:
        token = self.session_token
        if token is None or self.client is None or self.client.session_id is None:
            return False
        try:
            morsel = SimpleCookie(headers.get("cookie", "")).get(self.cookie_name)
        except CookieError:
            return False
        return morsel is not None and hmac.compare_digest(morsel.value, token)

    def login(self, fields: dict) -> tuple:
        username, token = fields["username"], fields["token"]
        if not isinstance(username, str) or not isinstance(token, str):
            raise ValueError("username and token must be text")

        with self.login_lock:
            if self.client is not None and self.client.session_id is not None:
                if not self.same_credentials(username, token):
                    return reply(409, {"error": f"This gateway is in use by {self.client.username}"})
            else:
                client = CollaborationClient(self.server_address, self.download_dir)
                self.call(client.connect(username, token))
                self.client = client
                self.credentials = (username, token)
                self.history = []
                self.delivered_count = 0
                self.transfers = []
                self.away = False
            self.last_poll = time.monotonic()
            self.session_token = secrets.token_hex(32)

        cookie = f"{self.cookie_name}={self.session_token}; HttpOnly; SameSite=Strict; Path=/"
        return reply(200, {"username": username}, {self.cookie_name: cookie})

    def same_credentials(self, username: str, token: str) -> bool:
        current_username, current_token = self.credentials
        return (hmac.compare_digest(username.encode(), current_username.encode())
                and hmac.compare_digest(token.encode(), current_token.encode()))

    def logout(self, fields: dict) -> tuple:
        self.call(self.client.disconnect())
        self.session_token = None
        self.credentials = None
        return reply(200, {"status": "OK"}, {self.cookie_name: f"{self.cookie_name}=; Max-Age=0; Path=/"})

    def state(self, fields: dict) -> tuple:
        self.last_poll = time.monotonic()
        if self.away:
            self.call(self.client.set_presence(True))
            self.away = False
        return reply(200, self.call(self.snapshot()))

    def watch_browser(self) -> None:
        while True:
            time.sleep(WATCH_INTERVAL)
            with self.login_lock:
                client = self.client
                if client is None or client.session_id is None or self.away:
                    continue
                if time.monotonic() - self.last_poll < BROWSER_TIMEOUT:
                    continue
                try:
                    self.call(client.set_presence(False))
                    self.away = True
                    print(f"[Gateway] Page closed, {client.username} shown as away")
                except Exception as e:
                    print(f"[Gateway] Set away failed: {e}")

    async def snapshot(self) -> dict:
        self.sync_history()
        files = sorted(name for name in os.listdir(self.download_dir) if not name.startswith("."))
        return {
            "username": self.client.username,
            "users": self.client.active_users,
            "messages": self.history[-MAX_HISTORY:],
            "errors": self.client.errors[-5:],
            "transfers": self.transfers[-20:],
            "progress": self.client.files.progress(),
            "files": files,
            "download_dir": str(self.download_dir),
        }

    def sync_history(self) -> None:
        new_messages = self.client.messages[self.delivered_count:]
        self.delivered_count += len(new_messages)
        self.history.extend(new_messages)

    def send_message(self, fields: dict) -> tuple:
        text, receiver = fields["text"], fields.get("receiver") or "ALL"
        if not isinstance(text, str) or not isinstance(receiver, str) or not text:
            raise ValueError("text and receiver must be non-empty text")
        self.call(self.post_message(text, receiver))
        return reply(200, {"status": "OK"})

    async def post_message(self, text: str, receiver: str) -> None:
        await self.client.send_message(text, receiver)
        self.sync_history()
        self.history.append({"Sender": self.client.username, "Receiver": receiver, "Text": text})

    def send_file(self, fields: dict) -> tuple:
        path, receiver = Path(fields["path"]), fields["receiver"]
        if not path.is_file():
            raise ValueError(f"File not found: {path}")
        entry = {"file": path.name, "receiver": receiver, "status": "SENDING", "error": ""}
        asyncio.run_coroutine_threadsafe(self.run_transfer(entry, path, receiver), self.loop)
        return reply(200, {"status": "SENDING"})

    async def run_transfer(self, entry: dict, path: Path, receiver: str) -> None:
        self.transfers.append(entry)
        try:
            await self.client.send_file(path, receiver)
            entry["status"] = "DONE"
        except Exception as e:
            entry["status"] = "FAILED"
            entry["error"] = str(e) or type(e).__name__

    def shutdown(self) -> None:
        if self.client is not None and self.client.session_id is not None:
            self.call(self.client.disconnect())


class RstBlocker:
    def __init__(self, port: int) -> None:
        self.port = port
        self.table = f"rudp_gateway_{port}"
        self.nft = shutil.which("nft")
        self.iptables = shutil.which("iptables")
        self.iptables_rule = ["OUTPUT", "-p", "tcp", "--sport", str(port),
                              "--tcp-flags", "RST", "RST", "-j", "DROP"]

    def enable(self) -> None:
        if self.nft:
            subprocess.run([self.nft, "add", "table", "inet", self.table], check=True)
            subprocess.run([self.nft, "add", "chain", "inet", self.table, "output",
                            "{ type filter hook output priority 0 ; }"], check=True)
            subprocess.run([self.nft, "add", "rule", "inet", self.table, "output", "tcp", "sport",
                            str(self.port), "tcp", "flags", "&", "rst", "==", "rst", "drop"], check=True)
        elif self.iptables:
            subprocess.run([self.iptables, "-A", *self.iptables_rule], check=True)
        else:
            sys.exit("Need nft or iptables to block kernel RST packets")

    def disable(self) -> None:
        if self.nft:
            subprocess.run([self.nft, "delete", "table", "inet", self.table], check=False)
        elif self.iptables:
            subprocess.run([self.iptables, "-D", *self.iptables_rule], check=False)


def drop_privileges() -> None:
    uid, gid = os.environ.get("SUDO_UID"), os.environ.get("SUDO_GID")
    if uid is None or gid is None:
        print("Warning: SUDO_UID is not set, so the gateway keeps running as root")
        return
    os.setgroups([])
    os.setegid(int(gid))
    os.seteuid(int(uid))


def restore_privileges() -> None:
    if os.geteuid() != 0:
        os.seteuid(0)
        os.setegid(0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Web gateway for the Reliable UDP chat")
    parser.add_argument("--http-ip", required=True, help="IP of a real interface, not 127.0.0.1")
    parser.add_argument("--http-port", type=int, default=8001)
    parser.add_argument("--server-host", default="127.0.0.1", help="host of server.py")
    parser.add_argument("--server-port", type=int, default=9000)
    parser.add_argument("--downloads", type=Path, default=None)
    args = parser.parse_args()

    if args.http_ip.startswith("127.") or args.http_ip == "0.0.0.0":
        sys.exit("--http-ip must be the IP of a real interface: the raw backend refuses loopback")
    if os.geteuid() != 0:
        sys.exit("Raw sockets need root. Run this gateway with sudo.")

    download_dir = (args.downloads or Path("downloads") / str(args.http_port)).resolve()

    blocker = RstBlocker(args.http_port)
    blocker.enable()
    def cleanup() -> None:
        restore_privileges()
        blocker.disable()
    atexit.register(cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    raw_socket = create_raw_socket()
    drop_privileges()
    start_log_file(f"gateway_{args.http_port}")
    download_dir.mkdir(parents=True, exist_ok=True)

    gateway = WebGateway((args.server_host, args.server_port), download_dir, args.http_port)
    print(f"Open http://{args.http_ip}:{args.http_port}/chat.html")
    try:
        run_backend_reliable(args.http_ip, args.http_port, gateway.app.routes, raw_socket)
    except KeyboardInterrupt:
        pass
    finally:
        gateway.shutdown()


if __name__ == "__main__":
    main()
