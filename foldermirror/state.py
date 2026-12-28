"""Хранилище состояния синхронизации (SQLite)."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    mapping       TEXT NOT NULL,
    rel           TEXT NOT NULL,
    local_size    INTEGER NOT NULL,
    local_mtime   INTEGER NOT NULL,
    local_md5     TEXT,
    remote_md5    TEXT,
    remote_modified TEXT,
    synced_at     TEXT NOT NULL,
    PRIMARY KEY (mapping, rel)
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
"""


class StateStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def get(self, mapping: str, rel: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM files WHERE mapping=? AND rel=?", (mapping, rel)
            ).fetchone()
            return dict(row) if row else None

    def all_for(self, mapping: str) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM files WHERE mapping=?", (mapping,)
            ).fetchall()
            return {r["rel"]: dict(r) for r in rows}

    def upsert(
        self,
        mapping: str,
        rel: str,
        local_size: int,
        local_mtime: int,
        local_md5: str | None,
        remote_md5: str | None,
        remote_modified: str | None,
        synced_at: str,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO files (mapping, rel, local_size, local_mtime, local_md5,
                                   remote_md5, remote_modified, synced_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(mapping, rel) DO UPDATE SET
                    local_size=excluded.local_size,
                    local_mtime=excluded.local_mtime,
                    local_md5=excluded.local_md5,
                    remote_md5=excluded.remote_md5,
                    remote_modified=excluded.remote_modified,
                    synced_at=excluded.synced_at
                """,
                (mapping, rel, local_size, local_mtime, local_md5,
                 remote_md5, remote_modified, synced_at),
            )
            self._conn.commit()

    def delete(self, mapping: str, rel: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM files WHERE mapping=? AND rel=?", (mapping, rel)
            )
            self._conn.commit()

    def delete_prefix(self, mapping: str, prefix: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM files WHERE mapping=? AND (rel=? OR rel LIKE ?)",
                (mapping, prefix, prefix + "/%"),
            )
            self._conn.commit()

    def stats(self, mapping: str | None = None) -> dict[str, int]:
        with self._lock:
            if mapping:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS n, COALESCE(SUM(local_size),0) AS s "
                    "FROM files WHERE mapping=?",
                    (mapping,),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS n, COALESCE(SUM(local_size),0) AS s FROM files"
                ).fetchone()
            return {"files": int(row["n"]), "bytes": int(row["s"])}
