"""Клиент REST API Яндекс Диска (только стандартная библиотека)."""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from .status import SyncStatus

log = logging.getLogger(__name__)

API_BASE = "https://cloud-api.yandex.net/v1/disk"
RETRY_STATUSES = {429, 500, 502, 503, 504}
ITEM_FIELDS = (
    "_embedded.items.name,_embedded.items.path,_embedded.items.type,"
    "_embedded.items.size,_embedded.items.modified,_embedded.items.md5,"
    "_embedded.total"
)


class DiskApiError(Exception):
    def __init__(self, status: int, message: str, body: str = ""):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message
        self.body = body


class NotFoundError(DiskApiError):
    pass


class SyncCancelled(Exception):
    """Операция прервана из-за остановки синхронизации."""


def _looks_like_dir_exists(exc: DiskApiError) -> bool:
    text = f"{exc.body} {exc.message}".lower()
    return (
        "existentdirectory" in text
        or "already exists" in text
        or "уже существует" in text
    )


def _looks_like_path_missing(exc: DiskApiError) -> bool:
    text = f"{exc.body} {exc.message}".lower()
    return (
        "doesntexists" in text
        or "disknotfound" in text
        or "doesn't exist" in text
        or "does not exist" in text
        or "не существует" in text
    )


def _quote(path: str) -> str:
    return urllib.parse.quote(path, safe="")


def _parse_error(body: bytes) -> str:
    try:
        data = json.loads(body.decode("utf-8", "replace"))
    except (ValueError, AttributeError):
        return body.decode("utf-8", "replace")[:300]
    parts = [data.get("error", ""), data.get("description", ""), data.get("message", "")]
    return " | ".join(p for p in parts if p) or str(data)[:300]


class YandexDiskClient:
    def __init__(self, token: str, max_retries: int = 4, timeout: float = 60.0):
        if not token:
            raise ValueError("Не задан OAuth-токен Яндекс Диска")
        self.token = token
        self.max_retries = max_retries
        self.timeout = timeout
        self.cancel_event: threading.Event | None = None
        self.status: SyncStatus | None = None

    def _sleep(self, delay: float) -> None:
        """Пауза между повторами с проверкой отмены синхронизации."""
        ev = self.cancel_event
        if ev is not None:
            if ev.wait(delay):
                raise SyncCancelled("Синхронизация остановлена")
        else:
            time.sleep(delay)

    def _retry_wait(self, delay: float, text: str) -> None:
        """Пауза перед повтором с отображением причины в статусе."""
        if self.status is not None:
            self.status.update(reason=text)
        try:
            self._sleep(delay)
        finally:
            if self.status is not None and self.status.snapshot().reason == text:
                self.status.update(reason="")

    def _check_cancelled(self) -> None:
        ev = self.cancel_event
        if ev is not None and ev.is_set():
            raise SyncCancelled("Синхронизация остановлена")

    # ---------- низкоуровневые запросы ----------
    def _open(
        self,
        method: str,
        url: str,
        *,
        data: Any = None,
        headers: dict[str, str] | None = None,
        auth: bool = True,
        timeout: float | None = None,
        retries: int | None = None,
    ) -> tuple[int, dict[str, str], Any]:
        hdrs = dict(headers or {})
        if auth:
            hdrs["Authorization"] = f"OAuth {self.token}"
        hdrs.setdefault("User-Agent", "FolderMirror/0.1")
        max_retries = self.max_retries if retries is None else retries

        last_exc: Exception | None = None
        for attempt in range(max_retries + 1):
            self._check_cancelled()
            if hasattr(data, "seek"):
                data.seek(0)
            req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
            try:
                resp = urllib.request.urlopen(req, timeout=timeout or self.timeout)
                return resp.status, dict(resp.headers), resp
            except urllib.error.HTTPError as exc:
                try:
                    body = exc.read() if exc.fp is not None else b""
                finally:
                    exc.close()
                if exc.code in RETRY_STATUSES and attempt < max_retries:
                    delay = float(exc.headers.get("Retry-After", 0) or 0) or min(2 ** attempt, 30)
                    log.warning("HTTP %s от %s, повтор через %.1f c", exc.code, url, delay)
                    self._retry_wait(delay, f"HTTP {exc.code} от API, повтор через {delay:.1f} с")
                    continue
                msg = _parse_error(body)
                if exc.code == 404:
                    raise NotFoundError(exc.code, msg, body.decode("utf-8", "replace")) from exc
                raise DiskApiError(exc.code, msg, body.decode("utf-8", "replace")) from exc
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                last_exc = exc
                if attempt < max_retries:
                    delay = min(2 ** attempt, 30)
                    log.warning("Сетевая ошибка (%s), повтор через %.1f c", exc, delay)
                    self._retry_wait(
                        delay, f"сетевая ошибка, повтор через {delay:.1f} с ({exc})"
                    )
                    continue
                raise
        assert last_exc is not None
        raise last_exc

    def _json(
        self,
        method: str,
        endpoint: str,
        params: dict[str, str] | None = None,
        ok_statuses: tuple[int, ...] = (200, 201, 202, 204),
    ) -> tuple[int, dict[str, Any]]:
        url = API_BASE + endpoint
        if params:
            url += "?" + urllib.parse.urlencode(params)
        status, _, resp = self._open(method, url)
        try:
            raw = resp.read()
        finally:
            resp.close()
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except ValueError:
            payload = {}
        if status not in ok_statuses:
            raise DiskApiError(status, _parse_error(raw))
        return status, payload

    # ---------- операции с ресурсами ----------
    def get_meta(self, path: str) -> dict[str, Any] | None:
        try:
            _, data = self._json(
                "GET",
                "/resources",
                {"path": path, "fields": "_embedded.items.name,_embedded.items.type,"
                                          "_embedded.items.size,_embedded.items.modified,"
                                          "_embedded.items.md5,"
                                          "name,path,type,size,modified,md5"},
            )
            return data
        except NotFoundError:
            return None

    def list_dir(self, path: str) -> list[dict[str, Any]]:
        """Рекурсивно не обходит; возвращает прямых детей папки."""
        result: list[dict[str, Any]] = []
        offset = 0
        limit = 1000
        while True:
            try:
                _, data = self._json(
                    "GET",
                    "/resources",
                    {
                        "path": path,
                        "limit": str(limit),
                        "offset": str(offset),
                        "fields": ITEM_FIELDS,
                    },
                )
            except NotFoundError:
                return []
            embedded = data.get("_embedded") or {}
            items = embedded.get("items") or []
            result.extend(items)
            total = int(embedded.get("total", len(result)) or 0)
            offset += len(items)
            if not items or offset >= total:
                break
        return result

    def ensure_dir(self, path: str, _depth: int = 0) -> None:
        """Создаёт папку, а при необходимости — всех её родителей.

        Яндекс Диск не создаёт родительские папки автоматически: PUT для
        вложенного пути без родителя отвечает 409 DiskPathDoesntExistsError.
        """
        path = path.rstrip("/")
        if path in ("", "disk:", "disk:/"):
            return
        if _depth > 100:
            raise DiskApiError(409, f"Слишком глубокая вложенность пути: {path}")
        try:
            self._json("PUT", "/resources", {"path": path})
            return
        except DiskApiError as exc:
            if exc.status != 409:
                raise
            if _looks_like_dir_exists(exc):
                return
            if _looks_like_path_missing(exc):
                parent = path.rsplit("/", 1)[0]
                if parent and parent != path:
                    self.ensure_dir(parent, _depth + 1)
                    try:
                        self._json("PUT", "/resources", {"path": path})
                    except DiskApiError as exc2:
                        if exc2.status == 409 and _looks_like_dir_exists(exc2):
                            return
                        meta = self.get_meta(path)
                        if meta and meta.get("type") == "dir":
                            return
                        raise
                    return
            meta = self.get_meta(path)
            if meta and meta.get("type") == "dir":
                return
            raise

    def get_upload_link(self, path: str, overwrite: bool = True) -> str:
        _, data = self._json(
            "GET",
            "/resources/upload",
            {"path": path, "overwrite": "true" if overwrite else "false"},
        )
        href = data.get("href")
        if not href:
            raise DiskApiError(500, f"API не вернул ссылку для загрузки {path}")
        return href

    def upload_file(self, local_path: Path, remote_path: str) -> None:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            self._check_cancelled()
            try:
                href = self.get_upload_link(remote_path, overwrite=True)
                size = local_path.stat().st_size
                with local_path.open("rb") as fh:
                    status, _, resp = self._open(
                        "PUT",
                        href,
                        data=fh,
                        headers={
                            "Content-Length": str(size),
                            "Content-Type": "application/octet-stream",
                        },
                        auth=False,
                        timeout=max(self.timeout, 30.0),
                        retries=0,
                    )
                    resp.read()
                    resp.close()
                    if status not in (200, 201, 202, 204):
                        raise DiskApiError(status, f"Ошибка загрузки {local_path}")
                    return
            except (DiskApiError, urllib.error.URLError, TimeoutError, OSError) as exc:
                if isinstance(exc, DiskApiError) and exc.status not in RETRY_STATUSES:
                    raise
                last_exc = exc
                if attempt < self.max_retries:
                    delay = min(2 ** attempt, 20)
                    log.warning("Загрузка %s не удалась (%s), повтор через %.1f c",
                                remote_path, exc, delay)
                    self._retry_wait(
                        delay, f"ошибка загрузки, повтор через {delay:.1f} с ({exc})"
                    )
                else:
                    raise
        assert last_exc is not None
        raise last_exc

    def get_download_link(self, remote_path: str) -> str:
        _, data = self._json("GET", "/resources/download", {"path": remote_path})
        href = data.get("href")
        if not href:
            raise DiskApiError(500, f"API не вернул ссылку для скачивания {remote_path}")
        return href

    def download_file(self, remote_path: str, local_path: Path) -> None:
        last_exc: Exception | None = None
        tmp = local_path.with_name(local_path.name + ".fmdownload")
        for attempt in range(self.max_retries + 1):
            self._check_cancelled()
            try:
                href = self.get_download_link(remote_path)
                local_path.parent.mkdir(parents=True, exist_ok=True)
                status, _, resp = self._open(
                    "GET", href, auth=False, timeout=max(self.timeout, 30.0), retries=0
                )
                if status != 200:
                    raise DiskApiError(status, f"Ошибка скачивания {remote_path}")
                try:
                    with tmp.open("wb") as out:
                        while True:
                            self._check_cancelled()
                            chunk = resp.read(1024 * 256)
                            if not chunk:
                                break
                            out.write(chunk)
                finally:
                    resp.close()
                tmp.replace(local_path)
                return
            except SyncCancelled:
                try:
                    if tmp.exists():
                        tmp.unlink()
                except OSError:
                    pass
                raise
            except (DiskApiError, urllib.error.URLError, TimeoutError, OSError) as exc:
                last_exc = exc
                try:
                    if tmp.exists():
                        tmp.unlink()
                except OSError:
                    pass
                if isinstance(exc, DiskApiError) and exc.status not in RETRY_STATUSES:
                    raise
                if attempt < self.max_retries:
                    delay = min(2 ** attempt, 20)
                    log.warning("Скачивание %s не удалось (%s), повтор через %.1f c",
                                remote_path, exc, delay)
                    self._retry_wait(
                        delay, f"ошибка скачивания, повтор через {delay:.1f} с ({exc})"
                    )
                else:
                    raise
        assert last_exc is not None
        raise last_exc

    def delete(self, path: str, permanently: bool = True) -> None:
        try:
            self._json(
                "DELETE",
                "/resources",
                {"path": path, "permanently": "true" if permanently else "false"},
            )
        except NotFoundError:
            pass

    def get_disk_info(self) -> dict[str, Any]:
        _, data = self._json(
            "GET", "",
            None,
        )
        return data
