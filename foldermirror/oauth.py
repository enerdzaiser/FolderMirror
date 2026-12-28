"""Получение OAuth-токена Яндекс Диска через браузер по умолчанию.

Схема: создаётся локальный HTTP-сервер на 127.0.0.1, в браузере открывается
страница авторизации Яндекс OAuth с PKCE (без client_secret). После нажатия
«Разрешить» браузер перенаправляется на http://localhost:<порт>/callback?code=...,
код автоматически обменивается на access_token.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import threading
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

AUTH_URL = "https://oauth.yandex.ru/authorize"
TOKEN_URL = "https://oauth.yandex.ru/token"
APP_NEW_AUTH_URL = "https://oauth.yandex.ru/client/new/id/"
APP_NEW_API_URL = "https://oauth.yandex.ru/client/new/"
CALLBACK_PORT = 53682
CALLBACK_PATH = "/callback"
REQUESTED_SCOPES = ["cloud_api:disk.read", "cloud_api:disk.write", "cloud_api:disk.info"]


class OAuthError(Exception):
    pass


def callback_redirect_uri(port: int = CALLBACK_PORT) -> str:
    return f"http://localhost:{port}{CALLBACK_PATH}"


def pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)  # 86 символов, допустимо 43..128
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
        .rstrip(b"=")
        .decode("ascii")
    )
    return verifier, challenge


def build_authorize_url(client_id: str, redirect_uri: str, state: str,
                        code_challenge: str,
                        auth_url: str = AUTH_URL) -> str:
    params = {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "state": state,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    return f"{auth_url}?{urllib.parse.urlencode(params)}"


def build_implicit_url(client_id: str, auth_url: str = AUTH_URL) -> str:
    return f"{auth_url}?{urllib.parse.urlencode({'response_type': 'token', 'client_id': client_id})}"


def exchange_code(code: str, client_id: str, code_verifier: str,
                  token_url: str = TOKEN_URL, timeout: float = 30.0) -> dict[str, Any]:
    data = urllib.parse.urlencode({
        "grant_type": "authorization_code",
        "code": code,
        "client_id": client_id,
        "code_verifier": code_verifier,
    }).encode("ascii")
    req = urllib.request.Request(
        token_url, data=data, method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded",
                 "User-Agent": "FolderMirror/0.2"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read() if exc.fp is not None else b""
        try:
            exc.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            err = json.loads(body.decode("utf-8"))
        except ValueError:
            err = {}
        desc = err.get("error_description") or err.get("error") or body.decode("utf-8", "replace")
        raise OAuthError(f"Яндекс OAuth отклонил обмен кода: {desc}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise OAuthError(f"Не удалось обменять код на токен: {exc}") from exc

    token = payload.get("access_token")
    if not token:
        raise OAuthError(f"В ответе OAuth нет access_token: {payload}")
    return payload


_PAGE_OK = """<!doctype html><html lang="ru"><head><meta charset="utf-8">
<title>FolderMirror</title></head><body style="font-family:sans-serif;padding:2em">
<h2>Готово!</h2><p>Доступ к Яндекс Диску разрешён. Эту вкладку можно закрыть
и вернуться в FolderMirror.</p></body></html>"""

_PAGE_ERR = """<!doctype html><html lang="ru"><head><meta charset="utf-8">
<title>FolderMirror</title></head><body style="font-family:sans-serif;padding:2em">
<h2>Ошибка авторизации</h2><p>{message}</p></body></html>"""


class _CallbackHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:  # тишина в консоли
        pass

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path != self.server.callback_path:  # type: ignore[attr-defined]
            self.send_response(404)
            self.end_headers()
            return
        qs = urllib.parse.parse_qs(parsed.query)
        result = {
            "code": (qs.get("code") or [None])[0],
            "state": (qs.get("state") or [None])[0],
            "error": (qs.get("error") or [None])[0],
            "error_description": (qs.get("error_description") or [None])[0],
        }
        self.server.result = result  # type: ignore[attr-defined]
        self.server.event.set()  # type: ignore[attr-defined]

        if result["error"]:
            html = _PAGE_ERR.format(
                message=result["error_description"] or result["error"]
            )
            status = 400
        else:
            html = _PAGE_OK
            status = 200
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def wait_for_callback(
    port: int,
    callback_path: str,
    timeout: float,
    on_ready: Callable[[str], None],
) -> dict[str, str | None]:
    """Поднимает локальный сервер, вызывает on_ready(redirect_uri) и ждёт callback."""
    try:
        server = ThreadingHTTPServer(("127.0.0.1", port), _CallbackHandler)
    except OSError as exc:
        raise OAuthError(
            f"Не удалось занять локальный порт {port} ({exc}). "
            "Закройте программу, которая его использует, и повторите."
        ) from exc
    server.callback_path = callback_path  # type: ignore[attr-defined]
    server.event = threading.Event()  # type: ignore[attr-defined]
    server.result = None  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        redirect_uri = f"http://localhost:{port}{callback_path}"
        on_ready(redirect_uri)
        if not server.event.wait(timeout):  # type: ignore[attr-defined]
            raise OAuthError(
                f"Не дождались подтверждения доступа за {timeout:.0f} c. "
                "Повторите авторизацию."
            )
        return server.result  # type: ignore[attr-defined]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def authorize_via_localhost(
    client_id: str,
    *,
    port: int = CALLBACK_PORT,
    timeout: float = 300.0,
    open_browser: Callable[[str], bool] = webbrowser.open,
    print_fn: Callable[[str], None] = print,
    token_url: str = TOKEN_URL,
) -> dict[str, Any]:
    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)

    def on_ready(redirect_uri: str) -> None:
        url = build_authorize_url(client_id, redirect_uri, state, challenge)
        print_fn("Открываю браузер по умолчанию для подтверждения доступа...")
        print_fn("Если браузер не открылся, перейдите вручную по ссылке:")
        print_fn(url)
        try:
            open_browser(url)
        except Exception as exc:  # noqa: BLE001
            print_fn(f"Не удалось открыть браузер автоматически: {exc}")

    result = wait_for_callback(port, CALLBACK_PATH, timeout, on_ready)
    if result.get("error"):
        desc = result.get("error_description") or result["error"]
        raise OAuthError(f"Доступ не разрешён: {desc}")
    if result.get("state") != state:
        raise OAuthError("Параметр state не совпал — авторизация отклонена.")
    code = result.get("code")
    if not code:
        raise OAuthError("В callback не пришёл код подтверждения.")
    return exchange_code(code, client_id, verifier, token_url=token_url)
