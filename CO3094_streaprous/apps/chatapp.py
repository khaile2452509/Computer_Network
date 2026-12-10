from __future__ import annotations

import asyncio
import hmac
from http.cookies import CookieError, SimpleCookie
import json
import os
from pathlib import Path
import secrets
import threading
import time

from client import CollaborationClient
from daemon import StreapRous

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
        self.channels = ["general"]
        self.app.route("/login", methods=["POST"])(self.handle(self.login, auth=False))
        self.app.route("/logout", methods=["POST"])(self.handle(self.logout))
        self.app.route("/get-list", methods=["GET"])(self.handle(self.state))
        self.app.route("/add-list", methods=["POST"])(self.handle(self.add_list))
        self.app.route("/connect-peer", methods=["POST"])(self.handle(self.connect_peer))
        self.app.route("/send-peer", methods=["POST"])(self.handle(self.send_peer))
        self.app.route("/broadcast-peer", methods=["POST"])(self.handle(self.broadcast_peer))
        self.app.route("/send-file", methods=["POST"])(self.handle(self.send_file))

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
                if client.session_id is None:
                    return reply(401, {"error": "Login failed"})
                self.client = client
                self.credentials = (username, token)
                self.history = []
                self.channels = ["general"]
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
            "channels": self.channels,
            "messages": [m for m in self.history if m["channel"] in self.channels][-MAX_HISTORY:],
            "errors": self.client.errors[-5:],
            "transfers": self.transfers[-20:],
            "progress": self.client.files.progress(),
            "files": files,
            "download_dir": str(self.download_dir),
        }

    def sync_history(self) -> None:
        new_messages = self.client.messages[self.delivered_count:]
        self.delivered_count += len(new_messages)
        for message in new_messages:
            self.record(dict(message))

    def record(self, message: dict) -> None:
        if message["Receiver"] == "ALL":
            message["channel"] = message.get("Channel") or "general"
        else:
            other = message["Receiver"] if message["Sender"] == self.client.username else message["Sender"]
            message["channel"] = "@" + other
            if message["channel"] not in self.channels:
                self.channels.append(message["channel"])
        self.history.append(message)

    def add_list(self, fields: dict) -> tuple:
        channel = fields["channel"]
        if not isinstance(channel, str) or not 0 < len(channel) <= 32 or channel.startswith("@"):
            raise ValueError("channel must be 1-32 characters and not start with @")
        if channel not in self.channels:
            self.channels.append(channel)
        return reply(200, {"channels": self.channels})

    def connect_peer(self, fields: dict) -> tuple:
        peer = fields["peer"]
        if peer not in self.client.peers or peer == self.client.username:
            raise ValueError(f"{peer} is not an online peer")
        if "@" + peer not in self.channels:
            self.channels.append("@" + peer)
        return reply(200, {"channel": "@" + peer, "address": "%s:%d" % self.client.peers[peer]})

    def send_peer(self, fields: dict) -> tuple:
        return self.post(fields["text"], fields["peer"], "")

    def broadcast_peer(self, fields: dict) -> tuple:
        return self.post(fields["text"], "ALL", fields.get("channel") or "general")

    def post(self, text, receiver, channel) -> tuple:
        if not isinstance(text, str) or not isinstance(receiver, str) or not isinstance(channel, str) or not text:
            raise ValueError("text, peer and channel must be text")
        self.call(self.post_message(text, receiver, channel))
        return reply(200, {"status": "OK"})

    async def post_message(self, text: str, receiver: str, channel: str) -> None:
        await self.client.send_message(text, receiver, channel)
        self.sync_history()
        self.record({"Sender": self.client.username, "Receiver": receiver, "Channel": channel, "Text": text})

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
            error = await self.client.send_file(path, receiver)
            if error is None:
                entry["status"] = "DONE"
            else:
                entry["status"] = "FAILED"
                entry["error"] = error
        except Exception as e:
            entry["status"] = "FAILED"
            entry["error"] = str(e) or type(e).__name__

    def shutdown(self) -> None:
        if self.client is not None and self.client.session_id is not None:
            self.call(self.client.disconnect())


def create_chatapp(ip, port, server_address, download_dir):
    download_dir.mkdir(parents=True, exist_ok=True)
    gateway = WebGateway(server_address, download_dir, port)
    gateway.app.prepare_address(ip, port)
    gateway.app.run()
