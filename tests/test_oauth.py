"""Тесты OAuth-мастера: PKCE, локальный callback и обмен кода на токен."""

from __future__ import annotations

import base64
import hashlib
import json
import socket
import sys
import threading
import time
import unittest
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from foldermirror import oauth
from foldermirror.oauth import (
    OAuthError,
    build_authorize_url,
    build_implicit_url,
    exchange_code,
    pkce_pair,
    wait_for_callback,
)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class FakeTokenServer:
    def __init__(self, response: dict | None = None, status: int = 200):
        self.response = response or {"access_token": "tok-123", "token_type": "bearer"}
        self.status = status
        self.requests: list[dict[str, list[str]]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length).decode("utf-8")
                outer.requests.append(urllib.parse.parse_qs(body))
                payload = json.dumps(outer.response).encode("utf-8")
                self.send_response(outer.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/token"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class OAuthTests(unittest.TestCase):
    def test_pkce_pair(self):
        verifier, challenge = pkce_pair()
        self.assertTrue(43 <= len(verifier) <= 128)
        expected = base64.urlsafe_b64encode(
            hashlib.sha256(verifier.encode("ascii")).digest()
        ).rstrip(b"=").decode("ascii")
        self.assertEqual(challenge, expected)
        self.assertNotEqual(pkce_pair()[0], verifier)

    def test_authorize_urls(self):
        url = build_authorize_url("cid", "http://localhost:53682/callback", "st",
                                  "chal")
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        self.assertEqual(qs["response_type"], ["code"])
        self.assertEqual(qs["client_id"], ["cid"])
        self.assertEqual(qs["redirect_uri"], ["http://localhost:53682/callback"])
        self.assertEqual(qs["code_challenge_method"], ["S256"])
        self.assertEqual(qs["state"], ["st"])
        imp = build_implicit_url("cid")
        self.assertIn("response_type=token", imp)
        self.assertIn("client_id=cid", imp)

    def test_exchange_code_success(self):
        srv = FakeTokenServer()
        try:
            data = exchange_code("code1", "cid", "verifier1", token_url=srv.url)
        finally:
            srv.close()
        self.assertEqual(data["access_token"], "tok-123")
        req = srv.requests[0]
        self.assertEqual(req["grant_type"], ["authorization_code"])
        self.assertEqual(req["code"], ["code1"])
        self.assertEqual(req["client_id"], ["cid"])
        self.assertEqual(req["code_verifier"], ["verifier1"])

    def test_exchange_code_error(self):
        srv = FakeTokenServer({"error": "invalid_grant", "error_description": "bad code"}, 400)
        try:
            with self.assertRaises(OAuthError) as ctx:
                exchange_code("bad", "cid", "v", token_url=srv.url)
        finally:
            srv.close()
        self.assertIn("bad code", str(ctx.exception))

    def test_full_localhost_flow(self):
        token_srv = FakeTokenServer()
        port = free_port()
        captured: dict = {}

        def fake_browser(url: str) -> bool:
            captured["url"] = url
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            redirect_uri = qs["redirect_uri"][0]
            state = qs["state"][0]
            captured["verifier_len"] = len(qs["code_challenge"][0])

            def hit():
                time.sleep(0.1)
                try:
                    with urllib.request.urlopen(
                        f"{redirect_uri}?code=the-code&state={state}", timeout=5
                    ) as resp:
                        captured["page"] = resp.read().decode("utf-8")
                except Exception as exc:  # noqa: BLE001
                    captured["error"] = str(exc)

            threading.Thread(target=hit, daemon=True).start()
            return True

        try:
            data = oauth.authorize_via_localhost(
                "cid", port=port, timeout=10, open_browser=fake_browser,
                print_fn=lambda *_: None, token_url=token_srv.url,
            )
        finally:
            token_srv.close()
        self.assertEqual(data["access_token"], "tok-123")
        self.assertIn("Готово", captured.get("page", ""))
        self.assertEqual(captured["verifier_len"], 43)
        req = token_srv.requests[0]
        self.assertEqual(req["code"], ["the-code"])
        self.assertTrue(req["code_verifier"][0])

    def test_flow_error_from_provider(self):
        port = free_port()

        def fake_browser(url: str) -> bool:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            redirect_uri = qs["redirect_uri"][0]
            state = qs["state"][0]

            def hit():
                time.sleep(0.1)
                try:
                    urllib.request.urlopen(
                        f"{redirect_uri}?error=access_denied&error_description=denied&state={state}",
                        timeout=5,
                    )
                except Exception:  # noqa: BLE001
                    pass

            threading.Thread(target=hit, daemon=True).start()
            return True

        with self.assertRaises(OAuthError) as ctx:
            oauth.authorize_via_localhost(
                "cid", port=port, timeout=10, open_browser=fake_browser,
                print_fn=lambda *_: None, token_url="http://127.0.0.1:1/unused",
            )
        self.assertIn("denied", str(ctx.exception))

    def test_state_mismatch_rejected(self):
        port = free_port()

        def fake_browser(url: str) -> bool:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            redirect_uri = qs["redirect_uri"][0]

            def hit():
                time.sleep(0.1)
                try:
                    urllib.request.urlopen(
                        f"{redirect_uri}?code=c&state=wrong-state", timeout=5
                    )
                except Exception:  # noqa: BLE001
                    pass

            threading.Thread(target=hit, daemon=True).start()
            return True

        with self.assertRaises(OAuthError):
            oauth.authorize_via_localhost(
                "cid", port=port, timeout=10, open_browser=fake_browser,
                print_fn=lambda *_: None, token_url="http://127.0.0.1:1/unused",
            )

    def test_wait_for_callback_ignores_other_paths_and_times_out(self):
        port = free_port()

        def on_ready(redirect_uri: str) -> None:
            try:
                urllib.request.urlopen(redirect_uri.replace("/callback", "/favicon.ico"),
                                       timeout=5)
            except Exception:  # noqa: BLE001
                pass

        with self.assertRaises(OAuthError):
            wait_for_callback(port, "/callback", 0.5, on_ready)


if __name__ == "__main__":
    unittest.main()
