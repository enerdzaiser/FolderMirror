"""Загрузка и сохранение конфигурации FolderMirror."""

from __future__ import annotations

import fnmatch
import json
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

if getattr(sys, "frozen", False):
    # В собранном exe конфиг, состояние и логи лежат рядом с exe
    APP_DIR = Path(sys.executable).resolve().parent
else:
    APP_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = APP_DIR / "config.json"

DEFAULT_EXCLUDES = [
    ".git",
    ".svn",
    "__pycache__",
    "*.tmp",
    "*.temp",
    "~$*",
    "*.part",
    "*.crdownload",
    "*.fmdownload",
    "Thumbs.db",
    "desktop.ini",
    ".DS_Store",
]


class ConfigError(Exception):
    pass


@dataclass
class FolderMapping:
    local: str
    remote: str = ""  # путь внутри remote_root; пусто = имя локальной папки


@dataclass
class Config:
    token: str = ""
    remote_root: str = "disk:/FolderMirror"
    folders: list[FolderMapping] = field(default_factory=list)
    exclude: list[str] = field(default_factory=lambda: list(DEFAULT_EXCLUDES))
    sync_deletions: bool = True
    conflict_policy: str = "newest"  # newest | local | remote
    poll_interval: float = 20.0
    stable_wait: float = 1.5
    max_upload_size_mb: float = 0.0  # 0 = без ограничения
    parallel_workers: int = 8  # максимум одновременных загрузок/скачиваний (1..16)
    adaptive_threads: bool = True  # быстро — больше потоков, большой/медленный файл — 1
    log_file: str = "foldermirror.log"
    state_file: str = "state.db"
    minimize_on_start: bool = True  # при запуске сразу в трей и старт синхронизации

    # --- удобные представления ---
    def effective_token(self) -> str:
        return os.environ.get("YANDEX_DISK_TOKEN", "").strip() or self.token.strip()

    def remote_root_clean(self) -> str:
        root = self.remote_root.strip().rstrip("/")
        if not root.startswith("disk:"):
            root = "disk:/" + root.lstrip("/")
        return root

    def remote_for(self, mapping: FolderMapping) -> str:
        sub = mapping.remote.strip().strip("/")
        if not sub:
            sub = Path(mapping.local).name
        return f"{self.remote_root_clean()}/{sub}"

    def is_excluded(self, rel_posix: str, is_dir: bool = False) -> bool:
        parts = rel_posix.split("/")
        for part in parts:
            for pattern in self.exclude:
                if fnmatch.fnmatch(part, pattern):
                    return True
        name = parts[-1]
        return any(fnmatch.fnmatch(name, p) for p in self.exclude)


def save_config(cfg: Config, path: Path = DEFAULT_CONFIG_PATH) -> None:
    data = {
        "token": cfg.token,
        "remote_root": cfg.remote_root,
        "folders": [{"local": f.local, "remote": f.remote} for f in cfg.folders],
        "exclude": cfg.exclude,
        "sync_deletions": cfg.sync_deletions,
        "conflict_policy": cfg.conflict_policy,
        "poll_interval": cfg.poll_interval,
        "stable_wait": cfg.stable_wait,
        "max_upload_size_mb": cfg.max_upload_size_mb,
        "parallel_workers": cfg.parallel_workers,
        "adaptive_threads": cfg.adaptive_threads,
        "log_file": cfg.log_file,
        "state_file": cfg.state_file,
        "minimize_on_start": cfg.minimize_on_start,
    }
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def load_config(path: Path = DEFAULT_CONFIG_PATH) -> Config:
    if not path.exists():
        raise ConfigError(
            f"Конфиг не найден: {path}. Создайте его командой: python main.py init"
        )
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"Не удалось прочитать конфиг {path}: {exc}") from exc

    cfg = Config()
    for key, value in data.items():
        if not hasattr(cfg, key):
            continue
        if key == "folders":
            cfg.folders = [
                FolderMapping(local=item["local"], remote=item.get("remote", ""))
                for item in value
            ]
        else:
            setattr(cfg, key, value)

    if cfg.conflict_policy not in ("newest", "local", "remote"):
        raise ConfigError("conflict_policy должен быть: newest, local или remote")
    return cfg


def resolve_path(value: str, base: Path = APP_DIR) -> Path:
    p = Path(value).expanduser()
    return p if p.is_absolute() else (base / p)
