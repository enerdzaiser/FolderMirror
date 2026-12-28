"""Тесты HTTP-клиента Яндекс Диска против локального mock-сервера."""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from foldermirror import api as api_mod
from foldermirror.api import (
    DiskApiError,
    NotFoundError,
    SyncCancelled,
    YandexDiskClient,
)


class MockYandexDisk:
    def __init__(self) -> None:
        self.token = "test-token"
        self.files: dict[str, bytes] = {}
        self.dirs: set[str] = {"disk:"}
        self.requests: list[tuple[str, str]] = []

    def meta(self, path: str) -> dict | None:
        if path in self.files:
            data = self.files[path]
            return {
                "name": path.rsplit("/", 1)[-1], "path": path, "type": "file",
                "size": len(data), "md5": hashlib.md5(data).hexdigest(),
                "modified": "2026-01-01T00:00:00+00:00",
            }
        if path in self.dirs:
            return {"name": path.rsplit("/", 1)[-1], "path": path, "type": "dir"}
        return None

    def children(self, path: str) -> list[dict]:
        prefix = path.rstrip("/") + "/"
        out: dict[str, dict] = {}
        for f in self.files:
            if f.startswith(prefix) and "/" not in f[len(prefix):]:
                out[f] = self.meta(f)
        for d in self.dirs:
            if d.startswith(prefix) and "/" not in d[len(prefix):]:
                out.setdefault(d, self.meta(d))
        return sorted(out.values(), key=lambda x: x["name"])


def make_handler(store: MockYandexDisk, base_url_holder: dict):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # тишина в тестах
            pass

        def _send(self, status: int, payload=None, raw: bytes | None = None,
                  headers: dict[str, str] | None = None):
            self.send_response(status)
            if payload is not None:
                body = json.dumps(payload).encode("utf-8")
                self.send_header("Content-Type", "application/json")
            else:
                body = raw or b""
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def _check_auth(self) -> bool:
            if self.headers.get("Authorization") != f"OAuth {store.token}":
                self._send(401, {"error": "UnauthorizedError", "message": "bad token"})
                return False
            return True

        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            store.requests.append(("GET", parsed.path))
            base = base_url_holder["base"]

            if parsed.path == "/download":
                path = qs["path"][0]
                if path not in store.files:
                    self._send(404, {"error": "DiskNotFoundError"})
                    return
                self._send(200, raw=store.files[path])
                return

            if not self._check_auth():
                return
            if parsed.path == "/v1/disk/busy":
                self._send(503, {"error": "ServiceUnavailable"},
                           headers={"Retry-After": "30"})
                return
            if parsed.path == "/v1/disk":
                self._send(200, {"user": {"login": "tester"},
                                 "total_space": 10 * 1024 ** 3,
                                 "used_space": 2 * 1024 ** 3})
                return
            if parsed.path == "/v1/disk/resources":
                path = qs.get("path", ["disk:/"])[0]
                meta = store.meta(path)
                if meta is None:
                    self._send(404, {"error": "DiskNotFoundError", "message": "not found"})
                    return
                if meta["type"] == "dir":
                    items = store.children(path)
                    offset = int(qs.get("offset", ["0"])[0])
                    limit = int(qs.get("limit", ["20"])[0])
                    chunk = items[offset:offset + limit]
                    meta = dict(meta, _embedded={"items": chunk, "total": len(items),
                                                 "limit": limit, "offset": offset})
                self._send(200, meta)
                return
            if parsed.path == "/v1/disk/resources/upload":
                path = qs["path"][0]
                href = f"{base}/upload?" + urllib.parse.urlencode({"path": path})
                self._send(200, {"href": href, "method": "PUT", "templated": False})
                return
            if parsed.path == "/v1/disk/resources/download":
                path = qs["path"][0]
                if path not in store.files:
                    self._send(404, {"error": "DiskNotFoundError"})
                    return
                href = f"{base}/download?" + urllib.parse.urlencode({"path": path})
                self._send(200, {"href": href, "method": "GET", "templated": False})
                return
            self._send(404, {"error": "Unknown"})

        def do_PUT(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            store.requests.append(("PUT", parsed.path))
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length else b""
            if parsed.path == "/upload":
                store.files[qs["path"][0]] = body
                self._send(201)
                return
            if not self._check_auth():
                return
            if parsed.path == "/v1/disk/resources":
                path = qs["path"][0]
                if path in store.dirs:
                    self._send(409, {"error": "DiskPathPointsToExistentDirectoryError"})
                    return
                # требуем существования родителя (как реальный API Диска)
                parent = path.rsplit("/", 1)[0]
                if path.count("/") > 1 and parent not in store.dirs:
                    self._send(409, {"error": "DiskPathDoesntExistsError",
                                     "message": "Specified path doesn't exists."})
                    return
                store.dirs.add(path)
                self._send(201)
                return
            self._send(404, {"error": "Unknown"})

        def do_DELETE(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            store.requests.append(("DELETE", parsed.path))
            if not self._check_auth():
                return
            path = qs.get("path", [""])[0]
            if path not in store.files and path not in store.dirs:
                self._send(404, {"error": "DiskNotFoundError"})
                return
            store.files.pop(path, None)
            store.dirs.discard(path)
            self._send(204)

    return Handler


class ApiClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = MockYandexDisk()
        holder: dict = {}
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.store, holder))
        self.port = self.server.server_address[1]
        holder["base"] = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self._old_base = api_mod.API_BASE
        api_mod.API_BASE = f"http://127.0.0.1:{self.port}/v1/disk"
        self.client = YandexDiskClient("test-token", max_retries=1, timeout=10)
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)

    def tearDown(self) -> None:
        api_mod.API_BASE = self._old_base
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def test_disk_info(self):
        info = self.client.get_disk_info()
        self.assertEqual(info["user"]["login"], "tester")

    def test_ensure_dir_upload_meta_list_download_delete(self):
        c = self.client
        c.ensure_dir("disk:/TestRoot")
        c.ensure_dir("disk:/TestRoot/Sub")
        c.ensure_dir("disk:/TestRoot/Sub")  # повторно — не ошибка

        src = self.tmp_path / "hello.txt"
        src.write_bytes(b"hello world")
        c.upload_file(src, "disk:/TestRoot/Sub/hello.txt")

        meta = c.get_meta("disk:/TestRoot/Sub/hello.txt")
        self.assertIsNotNone(meta)
        self.assertEqual(meta["size"], 11)
        self.assertEqual(meta["md5"], hashlib.md5(b"hello world").hexdigest())

        items = c.list_dir("disk:/TestRoot/Sub")
        self.assertEqual([i["name"] for i in items], ["hello.txt"])

        dst = self.tmp_path / "out" / "downloaded.txt"
        c.download_file("disk:/TestRoot/Sub/hello.txt", dst)
        self.assertEqual(dst.read_bytes(), b"hello world")
        self.assertFalse(dst.with_name(dst.name + ".fmdownload").exists())

        c.delete("disk:/TestRoot/Sub/hello.txt")
        self.assertIsNone(c.get_meta("disk:/TestRoot/Sub/hello.txt"))
        c.delete("disk:/TestRoot/Sub/hello.txt")  # повторное удаление не падает

    def test_ensure_dir_creates_missing_parents(self):
        # На Диске ещё нет ни FolderMirror, ни вложенных папок — ensure_dir
        # должен создать всю цепочку родителей, а не глотать 409.
        c = self.client
        c.ensure_dir("disk:/FolderMirror/Заказы/Gagarinsk.Мебель/Заказ 1")
        for expected in (
            "disk:/FolderMirror",
            "disk:/FolderMirror/Заказы",
            "disk:/FolderMirror/Заказы/Gagarinsk.Мебель",
            "disk:/FolderMirror/Заказы/Gagarinsk.Мебель/Заказ 1",
        ):
            self.assertIn(expected, self.store.dirs)
        c.ensure_dir("disk:/FolderMirror/Заказы/Gagarinsk.Мебель/Заказ 1")
        self.assertIn("disk:/FolderMirror/Заказы/Gagarinsk.Мебель/Заказ 1",
                      self.store.dirs)

        src = self.tmp_path / "file.txt"
        src.write_bytes(b"data")
        path = "disk:/FolderMirror/Заказы/Gagarinsk.Мебель/Заказ 1/файл.txt"
        c.upload_file(src, path)
        self.assertIn(path, self.store.files)

    def test_cancel_interrupts_retry_wait(self):
        client = YandexDiskClient("test-token", max_retries=5, timeout=5)
        ev = threading.Event()
        client.cancel_event = ev
        result: dict = {}

        def worker():
            try:
                client._json("GET", "/busy")
            except Exception as exc:  # noqa: BLE001
                result["exc"] = exc

        t = threading.Thread(target=worker, daemon=True)
        t.start()
        time.sleep(0.4)  # клиент успел получить 503 и ждёт Retry-After 30 c
        ev.set()
        t.join(timeout=3.0)
        self.assertFalse(t.is_alive(), "остановка не прервала ожидание повтора")
        self.assertIsInstance(result.get("exc"), SyncCancelled)

    def test_cancel_before_request(self):
        client = YandexDiskClient("test-token", max_retries=2, timeout=5)
        ev = threading.Event()
        ev.set()
        client.cancel_event = ev
        before = sum(1 for method, path in self.store.requests
                     if path == "/v1/disk")
        with self.assertRaises(SyncCancelled):
            client.get_disk_info()
        after = sum(1 for method, path in self.store.requests
                    if path == "/v1/disk")
        self.assertEqual(before, after)

    def test_concurrent_uploads(self):
        c = self.client
        c.ensure_dir("disk:/Concurrent/Sub")
        jobs = []
        for i in range(8):
            src = self.tmp_path / f"f{i}.txt"
            src.write_bytes(f"data-{i}".encode())
            jobs.append((src, f"disk:/Concurrent/Sub/f{i}.txt"))
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda job: c.upload_file(job[0], job[1]), jobs))
        for i in range(8):
            meta = c.get_meta(f"disk:/Concurrent/Sub/f{i}.txt")
            self.assertIsNotNone(meta)
            self.assertEqual(meta["size"], len(f"data-{i}".encode()))

    def test_not_found_and_auth_error(self):
        with self.assertRaises(NotFoundError):
            self.client.get_download_link("disk:/nope.bin")
        bad = YandexDiskClient("wrong", max_retries=0, timeout=10)
        with self.assertRaises(DiskApiError) as ctx:
            bad.get_disk_info()
        self.assertEqual(ctx.exception.status, 401)

    def test_list_pagination(self):
        self.store.dirs.add("disk:/Many")
        for i in range(5):
            self.store.files[f"disk:/Many/f{i}.txt"] = b"x"
        # лимит в клиенте 1000, поэтому проверим, что все 5 файлов получены
        items = self.client.list_dir("disk:/Many")
        self.assertEqual(len(items), 5)

    def test_download_missing_raises_not_found(self):
        with self.assertRaises(NotFoundError):
            self.client.download_file("disk:/nope.txt", self.tmp_path / "x.txt")


if __name__ == "__main__":
    unittest.main()
