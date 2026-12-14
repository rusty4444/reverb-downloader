#!/usr/bin/env python3
"""Reverb - self-hosted audiobook search, download and convert.

Finds audiobooks in the catalogues you switch on, downloads them, converts them
to chaptered M4B and files them as <Author>/<Title>/ in a folder Audiobookshelf
can watch. Reverb hosts no files itself. Only download books you have the right
to download.

Run it in Docker (see docker-compose.yml) or as a plain process:

    python3 app.py        # serve on $PORT (default 8788)

Environment:
    PORT                  port to listen on (default 8788)
    REVERB_HOST           address to bind (default 0.0.0.0)
    REVERB_LIBRARY        default library folder
    REVERB_CONFIG_DIR     where the database, covers and temp files live
    REVERB_ENCODE_WORKERS parallel ffmpeg encoders
"""

import base64
import binascii
import hashlib
import http.client
import html
import io
import json
import logging
import os
import queue
import hmac
import re
import secrets
import shutil
import sqlite3
import ssl
import subprocess
import sys
import socket
import threading
import time
import unicodedata
import concurrent.futures
import uuid
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

APP_VERSION = "0.5.5"
APP_NAME = "Reverb"
DEFAULT_PORT = int(os.environ.get("PORT", "8788"))

# REVERB_HOME is set when an installed update (CONFIG_DIR/update/app.py) runs, so it
# still finds static/ and the default config folder next to the original app.py.
SCRIPT_DIR = Path(os.environ.get("REVERB_HOME") or Path(__file__).resolve().parent)
STATIC_DIR = SCRIPT_DIR / "static"

# Inside the container, /data/audiobooks is the mounted audiobook library and
# /data/config is the persistent config volume. Locally they fall back to ./library
# and ./.reverb respectively.
IN_CONTAINER = Path("/data/audiobooks").exists()
if IN_CONTAINER:
    CONFIG_DIR = Path("/data/config")
    DEFAULT_LIBRARY = "/data/audiobooks"
else:
    CONFIG_DIR = SCRIPT_DIR / ".reverb"
    DEFAULT_LIBRARY = str(SCRIPT_DIR / "library")
# Either can be set explicitly, which is the usual way to run without Docker.
if os.environ.get("REVERB_CONFIG_DIR"):
    CONFIG_DIR = Path(os.environ["REVERB_CONFIG_DIR"]).expanduser()
if os.environ.get("REVERB_LIBRARY"):
    DEFAULT_LIBRARY = str(Path(os.environ["REVERB_LIBRARY"]).expanduser())
BIND_HOST = os.environ.get("REVERB_HOST", "0.0.0.0")

DB_PATH = CONFIG_DIR / "reverb.db"
COVERS_DIR = CONFIG_DIR / "covers"
TEMP_DIR = CONFIG_DIR / "temp"

HTTP_HEADERS = {"User-Agent": "Reverb/0.4 (+self-hosted audiobook downloader)"}
TIMEOUT = 60

# Limit concurrent ffmpeg AAC chunk encoders across all active conversions so
# multi-core encoding saturates the CPU cleanly without starving other NAS apps.
_CPU_COUNT = os.cpu_count() or 4
_ENCODE_WORKERS = max(2, min(8, int(os.environ.get("REVERB_ENCODE_WORKERS", str(max(2, _CPU_COUNT - 2))))))
_ENCODE_SEM = threading.Semaphore(_ENCODE_WORKERS)


# ---------------------------------------------------------------------------
# Download workspace, checkpoint state, ownership & cancellation
# ---------------------------------------------------------------------------

ACTIVE_DOWNLOAD_STATUSES = frozenset({"queued", "downloading", "converting"})


class _DownloadCancelled(Exception):
    """Raised inside a worker when its download is explicitly deleted/cancelled."""


class CancelDownloadError(Exception):
    """Raised when a download cannot be cancelled (not found or not active)."""
    def __init__(self, message, status=409):
        super().__init__(message)
        self.status = status


class _DownloadControl:
    def __init__(self, dl_id):
        self.dl_id = dl_id
        self.cancel_event = threading.Event()
        self.done_event = threading.Event()
        self.deleted = False
        self.cancelled = False
        self.delete_record = None
        self.cancel_record = None
        self._lock = threading.RLock()
        self._procs = set()
        self._closers = set()

    def add_proc(self, proc):
        with self._lock:
            self._procs.add(proc)
            cancelled = self.cancel_event.is_set()
        if cancelled:
            self._terminate_proc(proc)

    def remove_proc(self, proc):
        with self._lock:
            self._procs.discard(proc)

    def add_closer(self, closer):
        with self._lock:
            self._closers.add(closer)
            cancelled = self.cancel_event.is_set()
        if cancelled:
            self._invoke_closer(closer)

    def remove_closer(self, closer):
        with self._lock:
            self._closers.discard(closer)

    @staticmethod
    def _invoke_closer(closer):
        try:
            closer()
        except Exception:
            pass

    @staticmethod
    def _terminate_proc(proc):
        try:
            if proc.poll() is None:
                proc.terminate()
        except Exception:
            pass

    @staticmethod
    def _kill_proc(proc):
        try:
            if proc.poll() is None:
                proc.kill()
        except Exception:
            pass

    def cancel(self, deleted=False, cancelled=False):
        with self._lock:
            if deleted:
                self.deleted = True
            if cancelled:
                self.cancelled = True
            self.cancel_event.set()
            procs = list(self._procs)
            closers = list(self._closers)
        for closer in closers:
            self._invoke_closer(closer)
        for proc in procs:
            self._terminate_proc(proc)

    def force_kill_procs(self):
        with self._lock:
            procs = list(self._procs)
            closers = list(self._closers)
        for closer in closers:
            self._invoke_closer(closer)
        for proc in procs:
            self._kill_proc(proc)


_dl_lock = threading.Lock()
_dl_active = {}  # dl_id -> _DownloadControl
_dl_tls = threading.local()


def _current_ctrl():
    return getattr(_dl_tls, "ctrl", None)


def _check_cancelled(dl_id=None):
    ctrl = _current_ctrl()
    if ctrl is not None and (dl_id is None or ctrl.dl_id == dl_id):
        if ctrl.cancel_event.is_set():
            raise _DownloadCancelled("Download cancelled")
        return
    if dl_id is not None:
        with _dl_lock:
            c = _dl_active.get(dl_id)
            if c is not None and c.cancel_event.is_set():
                raise _DownloadCancelled("Download cancelled")


def _register_proc(proc):
    ctrl = _current_ctrl()
    if ctrl is not None:
        ctrl.add_proc(proc)


def _unregister_proc(proc):
    ctrl = _current_ctrl()
    if ctrl is not None:
        ctrl.remove_proc(proc)


def _register_closer(closer):
    ctrl = _current_ctrl()
    if ctrl is not None:
        ctrl.add_closer(closer)


def _unregister_closer(closer):
    ctrl = _current_ctrl()
    if ctrl is not None:
        ctrl.remove_closer(closer)


def _close_http_response(resp):
    """Force-unblock and close an open urllib/http.client response on cancellation."""
    try:
        fp = getattr(resp, "fp", None)
        raw = getattr(fp, "raw", None)
        sock = getattr(raw, "_sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
    except Exception:
        pass
    try:
        resp.close()
    except Exception:
        pass


def _dl_workspace(dl_id):
    return TEMP_DIR / id_dir(dl_id)


def _cleanup_workspace(dl_id):
    shutil.rmtree(_dl_workspace(dl_id), ignore_errors=True)


def _url_hash(url):
    return hashlib.sha256(str(url or "").encode("utf-8", "replace")).hexdigest()


def _safe_err_text(err):
    """Sanitize error messages so signed URLs / tokens / query secrets are never logged or stored."""
    text = str(err or "")
    text = re.sub(r"(https?://)([^/\s@]+@)?([^\s/?#]+)([^\s]*)", r"\1\3/<redacted>", text)
    text = re.sub(
        r"([?&](?:token|key|api_?key|sig|signature|auth|expires|x-amz-[^=]+)=)[^&\s]+",
        r"\1<redacted>",
        text,
        flags=re.I,
    )
    return text


_PUBLIC_ERR_URL_RE = re.compile(r"(?:https?|ftp)://[^\s'\"<>]+|magnet:\?[^\s'\"<>]+", re.I)
_PUBLIC_ERR_CRED_RE = re.compile(
    r"\b(?:bearer\s+[A-Za-z0-9._~+/=-]+|rvb_[A-Za-z0-9_-]+|"
    r"(?:api[_-]?key|token|secret|password|passwd|auth|sig|signature)\s*[:=]\s*[^\s,;'\"]+)",
    re.I,
)
_PUBLIC_ERR_PATH_RE = re.compile(
    r"(?:(?:[A-Za-z]:\\|/(?:Users|Volumes|home|root|var|tmp|etc|opt|data|share|srv|mnt|private)/)[^\s'\"<>:,;)]+)"
)


def _sanitize_public_error(err, *, query="", default="Upstream unavailable"):
    """Return a concise, safe error string without URLs, paths, credentials, or search queries."""
    if isinstance(err, urllib.error.HTTPError):
        return f"Upstream returned HTTP {err.code}"
    if isinstance(err, (TimeoutError, socket.timeout)):
        return "Request timed out"
    if isinstance(err, urllib.error.URLError):
        reason = getattr(err, "reason", None)
        if isinstance(reason, (TimeoutError, socket.timeout)):
            return "Request timed out"
        if isinstance(reason, socket.gaierror):
            return "Could not resolve catalogue host"
        raw = str(reason or "Could not reach catalogue")
    elif isinstance(err, ConnectionError):
        return "Connection failed"
    else:
        raw = str(err or "")
    text = _safe_err_text(raw)
    if query:
        q = str(query).strip()
        if len(q) >= 2:
            text = re.sub(re.escape(q), "", text, flags=re.I)
            q_enc = urllib.parse.quote(q)
            if q_enc != q:
                text = re.sub(re.escape(q_enc), "", text, flags=re.I)
    text = _PUBLIC_ERR_URL_RE.sub("", text)
    text = _PUBLIC_ERR_CRED_RE.sub("", text)
    text = _PUBLIC_ERR_PATH_RE.sub("", text)
    text = re.sub(r"[^\s@:/]+:[^\s@:/]+@[^\s]+", "", text)
    text = re.sub(r"\s+", " ", text).strip(" :;,-")
    if not text or len(text) < 3:
        return default
    return text[:160]


def _read_json(path):
    try:
        p = Path(path)
        if not p.exists():
            return {}
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_json_atomic(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(f".{p.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except Exception:
            pass
        raise


def _load_dl_state(tmp_dir):
    return _read_json(Path(tmp_dir) / "state.json")


def _save_dl_state(tmp_dir, state):
    _write_json_atomic(Path(tmp_dir) / "state.json", state)


def _update_dl_state(tmp_dir, **updates):
    state = _load_dl_state(tmp_dir)
    state.update(updates)
    _save_dl_state(tmp_dir, state)
    return state


def _has_resume_state(dl_id):
    ws = _dl_workspace(dl_id)
    if not ws.is_dir():
        return False
    try:
        return any(ws.iterdir())
    except OSError:
        return False


def _placement_manifest(record):
    try:
        rows = json.loads((record or {}).get("placed_files") or "[]")
        return rows if isinstance(rows, list) else []
    except (TypeError, ValueError):
        return []


_placement_lock = threading.RLock()


def _cleanup_placed_files(record):
    """Remove only this job's exact promoted inodes, restoring prior files on failure.

    Never recursively delete library folders or remove a file replaced by another job.
    The persisted intent also handles a crash between os.replace and completion status.
    """
    if not record:
        return
    manifest = _placement_manifest(record)
    lib = library_dir().resolve()
    with _placement_lock:
        for entry in reversed(manifest):
            try:
                dest = Path(entry["path"])
                if lib not in dest.parent.resolve().parents and dest.parent.resolve() != lib:
                    continue
                st = dest.lstat()
                if (st.st_dev, st.st_ino) != (entry.get("device"), entry.get("inode")):
                    continue
                backup = entry.get("backup")
                backup_path = _dl_workspace(record["id"]) / str(backup or "")
                ws = _dl_workspace(record["id"]).resolve()
                if backup and ws in backup_path.resolve().parents and backup_path.is_file():
                    os.replace(str(backup_path), str(dest))
                else:
                    dest.unlink()
                for parent in (dest.parent, dest.parent.parent):
                    if parent == lib or lib not in parent.resolve().parents:
                        break
                    try:
                        parent.rmdir()
                    except OSError:
                        break
            except FileNotFoundError:
                pass
        # Legacy rows predate manifests. Keep their historical single-file Delete behaviour.
        if not manifest and record.get("path"):
            p = Path(record["path"])
            if lib in p.parent.resolve().parents:
                p.unlink(missing_ok=True)


def _place_file_atomic(src, dest):
    """Preserve inputs and journal exact output ownership before atomic promotion."""
    _check_cancelled()
    src_p, dest_p = Path(src), Path(dest)
    dest_p.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest_p.with_name(f".{dest_p.name}.{uuid.uuid4().hex[:8]}.reverb.tmp")
    ctrl = _current_ctrl()
    try:
        try:
            os.link(str(src_p), str(tmp))
        except OSError:
            shutil.copy2(str(src_p), str(tmp))
        # Delete uses this same owner lock. The check, journal, promotion and output
        # registration form one serialized boundary, never a check-then-act window.
        lock = ctrl._lock if ctrl else _placement_lock
        with lock, _placement_lock:
            _check_cancelled()
            if ctrl:
                record = get_download(ctrl.dl_id)
                if not record or record.get("status") == "cancelled":
                    raise _DownloadCancelled("Download cancelled")
                entries = _placement_manifest(record)
                previous = next((r for r in entries if r.get("path") == str(dest_p)), None)
                existing = dest_p.lstat() if dest_p.exists() else None
                owned = bool(previous and existing and
                             (existing.st_dev, existing.st_ino) == (previous.get("device"), previous.get("inode")))
                backup = previous.get("backup", "") if owned and previous else ""
                if existing and not owned:
                    ws = _dl_workspace(ctrl.dl_id)
                    backup = "placement-backups/" + uuid.uuid4().hex + ".bak"
                    backup_path = ws / backup
                    backup_path.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        os.link(str(dest_p), str(backup_path))
                    except OSError:
                        shutil.copy2(str(dest_p), str(backup_path))
                st = tmp.stat()
                entry = {"path": str(dest_p), "device": st.st_dev, "inode": st.st_ino, "backup": backup}
                entries = [r for r in entries if r.get("path") != str(dest_p)] + [entry]
                # Intent is committed before replace. Cleanup compares exact inode IDs,
                # so a failed replace cannot delete the pre-existing destination.
                update_download(ctrl.dl_id, placed_files=json.dumps(entries))
            os.replace(str(tmp), str(dest_p))
        return dest_p
    except Exception:
        tmp.unlink(missing_ok=True)
        try:
            lib = library_dir().resolve()
            for parent in (dest_p.parent, dest_p.parent.parent):
                if parent == lib or lib not in parent.resolve().parents:
                    break
                try:
                    parent.rmdir()
                except OSError:
                    break
        except Exception:
            pass
        raise

def _prepare_clean_dir(path):
    """Recreate a scratch directory (e.g. conversion or extraction output) from scratch."""
    p = Path(path)
    shutil.rmtree(p, ignore_errors=True)
    p.mkdir(parents=True, exist_ok=True)
    return p

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

def init_db():
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    COVERS_DIR.mkdir(parents=True, exist_ok=True)
    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as db:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS downloads (
                id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                source_id TEXT NOT NULL,
                title TEXT NOT NULL,
                author TEXT NOT NULL,
                narrator TEXT NOT NULL DEFAULT '',
                duration_sec INTEGER,
                language TEXT NOT NULL DEFAULT 'English',
                cover_url TEXT NOT NULL DEFAULT '',
                audio_url TEXT NOT NULL DEFAULT '',
                chapter_urls TEXT NOT NULL DEFAULT '',
                path TEXT NOT NULL DEFAULT '',
                format TEXT NOT NULL DEFAULT 'm4b',
                status TEXT NOT NULL DEFAULT 'queued',
                error TEXT NOT NULL DEFAULT '',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                progress_pct INTEGER,
                detail TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS access_keys (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                key_hash TEXT NOT NULL UNIQUE,
                prefix TEXT NOT NULL,
                created_at TEXT NOT NULL,
                last_used_at TEXT NOT NULL DEFAULT ''
            );
            """
        )
        cols = {r[1] for r in db.execute("PRAGMA table_info(downloads)")}
        if "torbox_id" not in cols:
            db.execute("ALTER TABLE downloads ADD COLUMN torbox_id TEXT NOT NULL DEFAULT ''")
        for name, declaration in {
            "placed_files": "TEXT NOT NULL DEFAULT '[]'",
            "error_code": "TEXT NOT NULL DEFAULT ''",
            "error_hint": "TEXT NOT NULL DEFAULT ''",
            "error_diagnostic": "TEXT NOT NULL DEFAULT ''",
            "error_retryable": "INTEGER NOT NULL DEFAULT 1",
        }.items():
            if name not in cols:
                db.execute(f"ALTER TABLE downloads ADD COLUMN {name} {declaration}")
        # Return any in-flight downloads from a previous run to queued so startup recovery resumes them
        # from their preserved workspace/checkpoints without resetting partial progress or touching failed rows.
        db.execute(
            "UPDATE downloads SET status='queued', error='', "
            "detail='Queued to resume after restart', updated_at=? "
            "WHERE status IN ('downloading', 'converting')",
            (now_iso(),),
        )
        # Older releases surfaced busy ports as failures. Adopt those jobs into
        # the new waiting lane; do not auto-retry unrelated historical failures.
        db.execute(
            "UPDATE downloads SET status='queued', error='', error_code='', error_hint='', "
            "error_diagnostic='', detail='Waiting for torrent slot after update', updated_at=? "
            "WHERE status='failed' AND error_code='torrent_port'",
            (now_iso(),),
        )
        rows = db.execute("SELECT id, status FROM downloads").fetchall()
        recoverable = [
            r[0] for r in db.execute(
                "SELECT id FROM downloads WHERE status='queued' ORDER BY created_at ASC"
            ).fetchall()
        ]
    keep_ids = {rid for rid, st in rows if st in ACTIVE_DOWNLOAD_STATUSES or st == "failed"}
    # Clean up transient ffmpeg chunk scratch folders left behind by restarts
    for p in TEMP_DIR.glob("chunks-*"):
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
    # Clean up workspaces belonging only to deleted or already-completed downloads; preserve all
    # queued/downloading/converting/failed workspaces for resume/retry.
    with _dl_lock:
        active_ids = set(_dl_active.keys())
    for p in TEMP_DIR.glob("dl-*"):
        if not p.is_dir():
            continue
        rid = p.name[3:]
        if rid not in keep_ids and rid not in active_ids:
            shutil.rmtree(p, ignore_errors=True)
    return recoverable


def db_connect():
    return sqlite3.connect(DB_PATH, timeout=10)


def get_setting(key, default=None):
    with db_connect() as db:
        row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    if row is None:
        return default
    try:
        return json.loads(row[0])
    except Exception:
        return row[0]


def set_setting(key, value):
    with db_connect() as db:
        db.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value)),
        )


def get_settings():
    defaults = {
        "libraryPath": DEFAULT_LIBRARY,
        "format": "m4b",
        # A new install searches LibriVox (public domain) only. The others are switched on in Settings.
        "sources": {"fullaudiobooks": False, "goldenaudiobooks": False, "librivox": True, "irc": False, "knaben": False, "limetorrents": False, "audiobookbay": False, "piratebay": False},
        "irc": {
            "host": "irc.irchighway.net",
            "port": 6697,
            "tls": True,
            "channel": "#ebooks",
            "nick": "",
            "audioOnly": True,
        },
        "indexers": {
            "minSeeders": 0,
        },
        "updates": {
            "check": True,
        },
        "torbox": {
            "enabled": False,
            "apiKey": "",
            "mode": "smart",
            "removeAfter": True,
            "badge": True,
        },
        "audiobookshelf": {
            "enabled": True,
            "url": "",
            "apiKey": "",
            "libraryId": "",
            "provider": "audible",
        },
    }
    out = {}
    for k, v in defaults.items():
        val = get_setting(k, v)
        if k == "sources" and isinstance(val, dict):
            val = {name: bool(val.get(name, on)) for name, on in defaults["sources"].items()}
        elif k == "irc" and isinstance(val, dict):
            host = str(val.get("host") or defaults["irc"]["host"]).strip()
            try:
                port = int(val.get("port") or defaults["irc"]["port"])
            except (TypeError, ValueError):
                port = defaults["irc"]["port"]
            chan = str(val.get("channel") or defaults["irc"]["channel"]).strip()
            if chan and not chan.startswith("#"):
                chan = "#" + chan
            val = {
                "host": host,
                "port": max(1, min(65535, port)),
                "tls": bool(val.get("tls", defaults["irc"]["tls"])),
                "channel": chan or "#ebooks",
                "nick": str(val.get("nick") or "").strip()[:16],
                "audioOnly": bool(val.get("audioOnly", True)),
            }
        elif k == "audiobookshelf" and isinstance(val, dict):
            val = {
                "enabled": bool(val.get("enabled", True)),
                "url": str(val.get("url") or defaults["audiobookshelf"]["url"]).strip().rstrip("/"),
                "apiKey": str(val.get("apiKey") or "").strip(),
                "libraryId": str(val.get("libraryId") or "").strip(),
                "provider": str(val.get("provider") or "audible").strip() or "audible",
            }
        elif k == "updates" and isinstance(val, dict):
            val = {"check": bool(val.get("check", True))}
        elif k == "torbox" and isinstance(val, dict):
            mode = str(val.get("mode") or "smart")
            val = {
                "enabled": bool(val.get("enabled", False)),
                "apiKey": str(val.get("apiKey") or "").strip(),
                "mode": mode if mode in ("smart", "cached", "always") else "smart",
                "removeAfter": bool(val.get("removeAfter", True)),
                "badge": bool(val.get("badge", True)),
            }
        elif k == "indexers" and isinstance(val, dict):
            try:
                min_s = max(0, int(val.get("minSeeders", 0)))
            except (TypeError, ValueError):
                min_s = 0
            val = {
                "minSeeders": min_s,
            }
        out[k] = val
    return out


def public_settings():
    """Settings as the web page may see them: the Audiobookshelf token is replaced by a flag."""
    out = get_settings()
    abs_cfg = dict(out.get("audiobookshelf") or {})
    abs_cfg["apiKeySet"] = bool(abs_cfg.get("apiKey"))
    abs_cfg["apiKey"] = ""
    out["audiobookshelf"] = abs_cfg
    tb_cfg = dict(out.get("torbox") or {})
    tb_cfg["apiKeySet"] = bool(tb_cfg.get("apiKey"))
    tb_cfg["apiKey"] = ""
    out["torbox"] = tb_cfg
    return out

# ---------------------------------------------------------------------------
# Updates: check GitHub releases, install a newer app.py, roll back
# ---------------------------------------------------------------------------
#
# A release is installed as an "override" copy of app.py in CONFIG_DIR/update/.
# That folder is the persistent config volume in Docker, so the update survives a
# container restart. At start-up the built-in app.py hands over to the override
# when the override is newer, and deletes it once the built-in catches up (a pulled
# image or a git pull). If an override fails to start, the next start-up drops it
# and runs the built-in copy again.

UPDATE_REPO = os.environ.get("REVERB_UPDATE_REPO", "rusty4444/reverb-downloader").strip()
UPDATE_DIR = CONFIG_DIR / "update"
UPDATE_FILE = UPDATE_DIR / "app.py"
UPDATE_BOOT_MARK = UPDATE_DIR / "starting"
UPDATE_CHECK_TTL = 6 * 3600
_update_cache = {"at": 0.0, "data": None}
_update_lock = threading.Lock()
_install_lock = threading.Lock()
_VERSION_RE = re.compile(r'^APP_VERSION\s*=\s*"([^"]+)"', re.M)


def _ver_tuple(v):
    """'v0.4.2' -> (0, 4, 2). Unparseable parts count as 0."""
    parts = re.findall(r"\d+", str(v or "").split("-")[0].split("+")[0])
    return tuple(int(p) for p in parts[:4]) or (0,)


def running_override():
    try:
        return Path(sys.argv[0]).resolve() == UPDATE_FILE.resolve()
    except Exception:
        return False


def update_checks_enabled():
    if os.environ.get("REVERB_UPDATE_CHECK", "").strip().lower() in ("0", "false", "no", "off"):
        return False
    return bool((get_setting("updates", {}) or {}).get("check", True))


def _install_support():
    if os.environ.get("REVERB_UPDATE_INSTALL", "").strip().lower() in ("0", "false", "no", "off"):
        return False, "In-app install is switched off (REVERB_UPDATE_INSTALL=0)."
    try:
        UPDATE_DIR.mkdir(parents=True, exist_ok=True)
        probe = UPDATE_DIR / ".write-test"
        probe.write_text("ok")
        probe.unlink()
    except OSError as e:
        return False, f"The config folder is not writable: {e}"
    return True, ""


def _active_downloads():
    placeholders = ", ".join("?" for _ in ACTIVE_DOWNLOAD_STATUSES)
    with sqlite3.connect(DB_PATH) as db:
        return db.execute(
            f"SELECT COUNT(*) FROM downloads WHERE status IN ({placeholders})",
            tuple(sorted(ACTIVE_DOWNLOAD_STATUSES)),
        ).fetchone()[0]


def _fetch_releases():
    url = f"https://api.github.com/repos/{UPDATE_REPO}/releases?per_page=30"
    req = urllib.request.Request(url, headers={
        "User-Agent": f"Reverb/{APP_VERSION} (update check)",
        "Accept": "application/vnd.github+json",
    })
    with urllib.request.urlopen(req, timeout=20) as r:
        data = json.loads(r.read())
    out = []
    for rel in data if isinstance(data, list) else []:
        if rel.get("draft") or rel.get("prerelease"):
            continue
        tag = str(rel.get("tag_name") or "")
        if not re.match(r"^v?\d+\.\d+", tag):
            continue
        out.append({
            "version": tag.lstrip("v"),
            "tag": tag,
            "name": str(rel.get("name") or tag),
            "notes": str(rel.get("body") or "").strip(),
            "url": str(rel.get("html_url") or ""),
            "published_at": str(rel.get("published_at") or ""),
        })
    out.sort(key=lambda x: _ver_tuple(x["version"]), reverse=True)
    return out


def check_for_update(force=False):
    """Releases newer than this one, newest first, with their notes. Cached for 6 hours."""
    enabled = update_checks_enabled()
    supported, reason = _install_support()
    base = {
        "current": APP_VERSION,
        "repo": UPDATE_REPO,
        "enabled": enabled,
        "install": {"supported": supported, "reason": reason, "in_container": IN_CONTAINER},
        "override": running_override(),
    }
    if not enabled and not force:
        return {**base, "update_available": False, "latest": "", "releases": [], "checked_at": "", "error": ""}
    with _update_lock:
        cached = _update_cache["data"]
        if not force and cached and time.time() - _update_cache["at"] < UPDATE_CHECK_TTL:
            data = cached
        else:
            try:
                rels = _fetch_releases()
                data = {"releases": rels, "error": "", "checked_at": now_iso()}
                _update_cache.update(at=time.time(), data=data)
            except Exception as e:
                logging.warning("Update check failed: %s", e)
                data = {"releases": (cached or {}).get("releases", []), "error": f"Could not reach GitHub: {e}"[:300],
                        "checked_at": (cached or {}).get("checked_at", "")}
                # Try again in 30 minutes rather than on every page load.
                _update_cache.update(at=time.time() - UPDATE_CHECK_TTL + 1800, data=data)
    cur = _ver_tuple(APP_VERSION)
    newer = [r for r in data["releases"] if _ver_tuple(r["version"]) > cur]
    return {
        **base,
        "update_available": bool(newer),
        "latest": newer[0]["version"] if newer else (data["releases"][0]["version"] if data["releases"] else APP_VERSION),
        "releases": newer,
        "checked_at": data["checked_at"],
        "error": data["error"],
    }


def _restart_into(path, delay=1.0):
    """Replace this process with `path` after the HTTP response has gone out."""
    def go():
        time.sleep(delay)
        env = dict(os.environ, REVERB_HOME=str(SCRIPT_DIR))
        logging.info("Restarting into %s", path)
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        except Exception:
            pass
        os.execve(sys.executable, [sys.executable, str(path)], env)
    threading.Thread(target=go, daemon=True).start()


class UpdateError(Exception):
    def __init__(self, msg, status=400):
        super().__init__(msg)
        self.status = status


def install_update(version="", force=False):
    """Download app.py for a newer GitHub release, check it, save it as the override and restart."""
    supported, reason = _install_support()
    if not supported:
        raise UpdateError(reason, 409)
    if not _install_lock.acquire(blocking=False):
        raise UpdateError("An update is already being installed", 409)
    try:
        active = _active_downloads()
        if active and not force:
            raise UpdateError(f"{active} download(s) still running. Wait for them to finish, or update anyway "
                              "(they will resume automatically after restart).", 409)
        info = check_for_update(force=True)
        if info["error"] and not info["releases"]:
            raise UpdateError(info["error"], 502)
        want = str(version or "").lstrip("v") or info["latest"]
        rel = next((r for r in info["releases"] if r["version"] == want), None)
        if not rel:
            raise UpdateError(f"Version {want} is not a newer release of {UPDATE_REPO}", 404)
        src_url = f"https://raw.githubusercontent.com/{UPDATE_REPO}/{urllib.parse.quote(rel['tag'])}/app.py"
        req = urllib.request.Request(src_url, headers={"User-Agent": f"Reverb/{APP_VERSION} (updater)"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read(8 * 1024 * 1024 + 1)
        except Exception as e:
            raise UpdateError(f"Could not download {rel['tag']}: {e}", 502)
        if len(raw) > 8 * 1024 * 1024:
            raise UpdateError("The downloaded app.py is larger than 8 MB; refusing it", 502)
        try:
            text = raw.decode("utf-8")
            compile(text, "app.py", "exec")
        except Exception as e:
            raise UpdateError(f"The downloaded app.py does not compile: {e}", 502)
        m = _VERSION_RE.search(text)
        if not m or m.group(1) != rel["version"]:
            raise UpdateError(f"The downloaded app.py reports version {m.group(1) if m else 'unknown'}, "
                              f"expected {rel['version']}", 502)
        if "class Handler" not in text or "def main" not in text:
            raise UpdateError("The downloaded file does not look like Reverb's app.py", 502)
        UPDATE_DIR.mkdir(parents=True, exist_ok=True)
        tmp = UPDATE_DIR / "app.py.download"
        tmp.write_bytes(raw)
        os.replace(tmp, UPDATE_FILE)
        (UPDATE_DIR / "installed.json").write_text(json.dumps({
            "version": rel["version"], "tag": rel["tag"], "from": APP_VERSION,
            "sha256": hashlib.sha256(raw).hexdigest(), "installed_at": now_iso(),
        }, indent=1))
        UPDATE_BOOT_MARK.write_text(rel["version"])
        logging.info("Installed Reverb %s from %s; restarting", rel["version"], src_url)
        _restart_into(UPDATE_FILE)
        return {"ok": True, "version": rel["version"], "restarting": True}
    finally:
        _install_lock.release()


def rollback_update():
    """Drop the installed update and restart on the copy that shipped with this install."""
    if not running_override() and not UPDATE_FILE.exists():
        raise UpdateError("No installed update to roll back", 404)
    if _active_downloads():
        raise UpdateError("Downloads are still running. Wait for them to finish first.", 409)
    builtin = SCRIPT_DIR / "app.py"
    if not builtin.exists():
        raise UpdateError(f"The original app.py is missing from {SCRIPT_DIR}", 500)
    try:
        os.replace(UPDATE_FILE, UPDATE_DIR / "app.py.rolled-back")
    except FileNotFoundError:
        pass
    UPDATE_BOOT_MARK.unlink(missing_ok=True)
    m = _VERSION_RE.search(builtin.read_text("utf-8", errors="replace"))
    _restart_into(builtin)
    return {"ok": True, "version": m.group(1) if m else "", "restarting": True}


def maybe_hand_over_to_update():
    """Called first thing at start-up by the built-in app.py."""
    if running_override() or not UPDATE_FILE.exists():
        return
    try:
        m = _VERSION_RE.search(UPDATE_FILE.read_text("utf-8", errors="replace"))
        newer = m and _ver_tuple(m.group(1)) > _ver_tuple(APP_VERSION)
        if not newer:
            print(f"  Removing installed update {m.group(1) if m else '?'}: this copy ({APP_VERSION}) is as new or newer")
            os.replace(UPDATE_FILE, UPDATE_DIR / "app.py.superseded")
            UPDATE_BOOT_MARK.unlink(missing_ok=True)
            return
        if UPDATE_BOOT_MARK.exists() and UPDATE_BOOT_MARK.read_text().strip() == "booting":
            # The last hand-over never reached "serving": put the update aside and run this copy.
            print(f"  Installed update {m.group(1)} failed to start last time; running {APP_VERSION} instead")
            os.replace(UPDATE_FILE, UPDATE_DIR / "app.py.failed")
            UPDATE_BOOT_MARK.unlink(missing_ok=True)
            return
        UPDATE_BOOT_MARK.write_text("booting")
        print(f"Reverb {APP_VERSION}: starting installed update {m.group(1)}")
        env = dict(os.environ, REVERB_HOME=str(SCRIPT_DIR))
        os.execve(sys.executable, [sys.executable, str(UPDATE_FILE)], env)
    except OSError as e:
        print(f"  Could not start installed update: {e}")


def mark_update_started():
    if running_override():
        UPDATE_BOOT_MARK.unlink(missing_ok=True)


def abs_test(url="", api_key=""):
    """Try an Audiobookshelf address and token (the saved ones when blank) and list its libraries."""
    saved = get_settings().get("audiobookshelf") or {}
    cfg = {
        "url": (str(url or "").strip() or saved.get("url") or "").rstrip("/"),
        "apiKey": str(api_key or "").strip() or saved.get("apiKey") or "",
    }
    if not cfg["url"]:
        return {"ok": False, "error": "Enter the Audiobookshelf server address."}
    if not re.match(r"^https?://", cfg["url"], re.I):
        return {"ok": False, "error": "The address must start with http:// or https://"}
    if not cfg["apiKey"]:
        return {"ok": False, "error": "Enter an Audiobookshelf API token."}
    try:
        res = _abs_request(cfg, "GET", "/api/libraries", timeout=15)
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            return {"ok": False, "error": "Audiobookshelf did not accept that token."}
        return {"ok": False, "error": "Audiobookshelf answered with error %s." % e.code}
    except Exception:
        return {"ok": False, "error": "Could not reach Audiobookshelf at that address."}
    libs = [
        {"id": lib.get("id", ""), "name": lib.get("name", ""), "mediaType": lib.get("mediaType", "")}
        for lib in (res.get("libraries") or []) if lib.get("id")
    ]
    return {"ok": True, "libraries": libs, "books": [x for x in libs if x["mediaType"] == "book"]}


def set_settings(new):
    current = get_settings()
    prev_abs = dict(current.get("audiobookshelf") or {})
    for k in ("libraryPath", "format"):
        if k in new and new[k] is not None:
            current[k] = new[k]
    if isinstance(new.get("sources"), dict):
        cur_sources = current["sources"]
        for s in ("fullaudiobooks", "goldenaudiobooks", "librivox", "irc", "knaben", "limetorrents", "audiobookbay", "piratebay"):
            if s in new["sources"]:
                cur_sources[s] = bool(new["sources"][s])
        current["sources"] = cur_sources
    if isinstance(new.get("indexers"), dict):
        cur_idx = dict(current["indexers"])
        inc = new["indexers"]
        if "minSeeders" in inc:
            try:
                cur_idx["minSeeders"] = max(0, int(inc["minSeeders"]))
            except (TypeError, ValueError):
                pass
        current["indexers"] = cur_idx
    if isinstance(new.get("audiobookshelf"), dict):
        cur_abs = dict(current["audiobookshelf"])
        inc = new["audiobookshelf"]
        if "enabled" in inc:
            cur_abs["enabled"] = bool(inc["enabled"])
        if "url" in inc:
            cur_abs["url"] = str(inc["url"] or "").strip().rstrip("/")
        # The token is never sent back to the page, so a blank field means "keep the saved one".
        if str(inc.get("apiKey") or "").strip():
            cur_abs["apiKey"] = str(inc["apiKey"]).strip()
        elif inc.get("apiKeyClear") is True:
            cur_abs["apiKey"] = ""
        if "libraryId" in inc:
            cur_abs["libraryId"] = str(inc["libraryId"] or "").strip()
        if "provider" in inc and str(inc["provider"]).strip():
            cur_abs["provider"] = str(inc["provider"]).strip()
        current["audiobookshelf"] = cur_abs
    if isinstance(new.get("irc"), dict):
        cur_irc = dict(current["irc"])
        inc = new["irc"]
        if "host" in inc and str(inc["host"]).strip():
            cur_irc["host"] = str(inc["host"]).strip()
        if "port" in inc:
            try:
                cur_irc["port"] = max(1, min(65535, int(inc["port"])))
            except (TypeError, ValueError):
                pass
        if "tls" in inc:
            cur_irc["tls"] = bool(inc["tls"])
        if "channel" in inc and str(inc["channel"]).strip():
            ch = str(inc["channel"]).strip()
            cur_irc["channel"] = ch if ch.startswith("#") else "#" + ch
        if "nick" in inc:
            cur_irc["nick"] = re.sub(r"[^A-Za-z0-9_\-\[\]]", "", str(inc["nick"] or "").strip())[:16]
        if "audioOnly" in inc:
            cur_irc["audioOnly"] = bool(inc["audioOnly"])
        current["irc"] = cur_irc
        # Reset persistent IRC connection if connection params changed
        try:
            _irc_client.reset_if_changed(cur_irc)
        except Exception:
            pass
    if isinstance(new.get("torbox"), dict):
        cur_tb = dict(current["torbox"])
        inc = new["torbox"]
        for flag in ("enabled", "removeAfter", "badge"):
            if flag in inc:
                cur_tb[flag] = bool(inc[flag])
        if str(inc.get("mode") or "") in ("smart", "cached", "always"):
            cur_tb["mode"] = str(inc["mode"])
        # Write-only like the Audiobookshelf token: blank keeps the saved key.
        if str(inc.get("apiKey") or "").strip():
            cur_tb["apiKey"] = str(inc["apiKey"]).strip()
        elif inc.get("apiKeyClear") is True:
            cur_tb["apiKey"] = ""
        current["torbox"] = cur_tb
    if isinstance(new.get("updates"), dict) and "check" in new["updates"]:
        current["updates"] = {"check": bool(new["updates"]["check"])}
    if current["format"] not in ("mp3", "m4b"):
        current["format"] = "m4b"
    current["libraryPath"] = str(current["libraryPath"]).strip() or DEFAULT_LIBRARY
    for k, v in current.items():
        set_setting(k, v)
    if _abs_scope_key(prev_abs) != _abs_scope_key(current.get("audiobookshelf") or {}):
        try:
            owned_invalidate(mark_discover=False, clear_index=True)
        except Exception:
            pass
    return current


def library_dir():
    """Resolved library directory, created if missing. Raises on bad path."""
    path = Path(get_settings()["libraryPath"]).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    return path


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%S")


def update_download(id, **fields):
    ctrl = _current_ctrl()
    if ctrl is not None and ctrl.dl_id == id:
        with ctrl._lock:
            if ctrl.cancel_event.is_set() or ctrl.deleted or ctrl.cancelled:
                return
            fields["updated_at"] = now_iso()
            cols = ", ".join(f"{k}=?" for k in fields)
            vals = list(fields.values())
            with db_connect() as db:
                db.execute(f"UPDATE downloads SET {cols} WHERE id=?", vals + [id])
            return
    fields["updated_at"] = now_iso()
    cols = ", ".join(f"{k}=?" for k in fields)
    vals = list(fields.values())
    with db_connect() as db:
        db.execute(f"UPDATE downloads SET {cols} WHERE id=?", vals + [id])


def _complete_download(id, **fields):
    """Atomically mark a download 'done' under the owner lock, serialized with cancel/delete."""
    ctrl = _current_ctrl()
    if ctrl is not None and ctrl.dl_id == id:
        with ctrl._lock:
            if ctrl.cancel_event.is_set() or ctrl.deleted or ctrl.cancelled:
                raise _DownloadCancelled("Download cancelled")
            row = get_download(id)
            if not row or row.get("status") == "cancelled":
                raise _DownloadCancelled("Download cancelled")
            fields["status"] = "done"
            update_download(id, **fields)
        return
    _check_cancelled(id)
    fields["status"] = "done"
    update_download(id, **fields)


def _write_cancelled_row(id):
    fields = {
        "status": "cancelled",
        "detail": "Cancelled",
        "progress_pct": 0,
        "path": "",
        "size_bytes": 0,
        "torbox_id": "",
        "error": "",
        "error_code": "",
        "error_hint": "",
        "error_diagnostic": "",
        "error_retryable": 1,
        "updated_at": now_iso(),
    }
    cols = ", ".join(f"{k}=?" for k in fields)
    vals = list(fields.values())
    with db_connect() as db:
        db.execute(f"UPDATE downloads SET {cols} WHERE id=?", vals + [id])


def _clear_cancelled_manifest(id):
    with db_connect() as db:
        db.execute(
            "UPDATE downloads SET placed_files='[]' WHERE id=? AND status='cancelled'",
            (id,),
        )


def create_download(record):
    id = uuid.uuid4().hex[:12]
    with db_connect() as db:
        db.execute(
            """
            INSERT INTO downloads(id, source, source_id, title, author, narrator,
                duration_sec, language, cover_url, audio_url, chapter_urls,
                format, status, created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (id, record["source"], record["source_id"], record["title"], record["author"],
             record.get("narrator", ""), record.get("duration_sec"), record.get("language", "English"),
             record.get("cover_url", ""), record.get("audio_url") or record.get("audioUrl", ""),
             json.dumps(record.get("chapter_urls", [])),
             record.get("format") if record.get("format") in ("m4b", "mp3") else get_settings()["format"],
             "queued", now_iso()),
        )
    return id


def list_downloads(limit=100):
    with db_connect() as db:
        cols = [d[0] for d in db.execute("SELECT name FROM pragma_table_info('downloads')")]
        rows = db.execute(
            "SELECT * FROM downloads ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
    out = []
    for r in rows:
        d = dict(zip(cols, r))
        try:
            d["chapter_urls"] = json.loads(d.get("chapter_urls") or "[]")
        except Exception:
            d["chapter_urls"] = []
        out.append(d)
    return out


def get_download(id):
    with db_connect() as db:
        cols = [d[0] for d in db.execute("SELECT name FROM pragma_table_info('downloads')")]
        row = db.execute("SELECT * FROM downloads WHERE id=?", (id,)).fetchone()
    if not row:
        return None
    d = dict(zip(cols, row))
    try:
        d["chapter_urls"] = json.loads(d.get("chapter_urls") or "[]")
    except Exception:
        d["chapter_urls"] = []
    return d


def delete_download(id):
    with _dl_lock:
        ctrl = _dl_active.get(id)
        if ctrl is not None:
            # Serialize with promotion and freeze its last persisted ownership manifest
            # before removing the queue row. The worker retains it for deferred cleanup.
            with ctrl._lock:
                d = get_download(id)
                frozen = ctrl.cancel_record if (ctrl.cancelled and ctrl.cancel_record) else d
                ctrl.delete_record = frozen
                ctrl.deleted = True
                ctrl.cancel_event.set()
        else:
            d = get_download(id)
            frozen = d
    if ctrl is not None:
        ctrl.cancel(deleted=True)
    if frozen and str(frozen.get("torbox_id") or "").strip():
        threading.Thread(target=torbox_forget, args=(frozen,), daemon=True).start()
    with db_connect() as db:
        db.execute("DELETE FROM downloads WHERE id=?", (id,))
    if ctrl is not None:
        if not ctrl.done_event.wait(1.0):
            ctrl.force_kill_procs()
            ctrl.done_event.wait(2.0)
        # The worker owns cleanup while any reader/writer may still be alive.
        if ctrl.done_event.is_set():
            _cleanup_placed_files(frozen)
            _cleanup_workspace(id)
    else:
        _cleanup_placed_files(frozen)
        _cleanup_workspace(id)
    return True


def cancel_download(id):
    """Cancel an active download, stop its worker, and discard partials/promoted outputs."""
    torbox_row = None
    with _dl_lock:
        ctrl = _dl_active.get(id)
        if ctrl is not None:
            # Serialize with promotion and final 'done' transition under the same owner lock
            # Delete uses: cancel either wins completely or sees 'done' and returns 409.
            with ctrl._lock:
                d = get_download(id)
                if not d:
                    raise CancelDownloadError("Not found", 404)
                if d.get("status") not in ACTIVE_DOWNLOAD_STATUSES:
                    raise CancelDownloadError("Only a queued or running download can be cancelled", 409)
                ctrl.cancel_record = d
                ctrl.cancelled = True
                ctrl.cancel_event.set()
                _write_cancelled_row(id)
                torbox_row = d
        else:
            d = get_download(id)
            if not d:
                raise CancelDownloadError("Not found", 404)
            if d.get("status") not in ACTIVE_DOWNLOAD_STATUSES:
                raise CancelDownloadError("Only a queued or running download can be cancelled", 409)
            _write_cancelled_row(id)
            torbox_row = d
            _cleanup_placed_files(d)
            _cleanup_workspace(id)
            _clear_cancelled_manifest(id)
    if ctrl is not None:
        ctrl.cancel(cancelled=True)
    if torbox_row and str(torbox_row.get("torbox_id") or "").strip():
        threading.Thread(target=torbox_forget, args=(torbox_row,), daemon=True).start()
    if ctrl is not None:
        if not ctrl.done_event.wait(1.0):
            ctrl.force_kill_procs()
            ctrl.done_event.wait(2.0)
    return {"cancelled": id, "status": "cancelled"}


def _dl_format(d):
    """Format for one download: its own choice, else the global setting."""
    f = (d or {}).get("format")
    return f if f in ("m4b", "mp3") else get_settings()["format"]


# ---------------------------------------------------------------------------
# Access keys (for Yarn and other API clients)
# ---------------------------------------------------------------------------

_KEY_PREFIX = "rvb_"
_key_touch = {}


def _key_hash(key):
    return hashlib.sha256(key.encode("utf-8", "replace")).hexdigest()


def auth_required():
    """True when every API call (web page included) must carry an access key."""
    return bool(get_setting("authRequireKey", False))


def list_access_keys():
    with db_connect() as db:
        rows = db.execute(
            "SELECT id, name, prefix, created_at, last_used_at FROM access_keys ORDER BY created_at DESC"
        ).fetchall()
    return [{"id": r[0], "name": r[1], "prefix": r[2], "created_at": r[3], "last_used_at": r[4]} for r in rows]


def create_access_key(name):
    name = re.sub(r"\s+", " ", str(name or "")).strip()[:60] or "Unnamed key"
    key = _KEY_PREFIX + secrets.token_urlsafe(32)
    rec = {"id": uuid.uuid4().hex[:10], "name": name, "prefix": key[:10], "created_at": now_iso(), "last_used_at": ""}
    with db_connect() as db:
        db.execute(
            "INSERT INTO access_keys(id, name, key_hash, prefix, created_at) VALUES(?,?,?,?,?)",
            (rec["id"], rec["name"], _key_hash(key), rec["prefix"], rec["created_at"]),
        )
    # The key itself is returned once and never stored.
    return {**rec, "key": key}


def revoke_access_key(id):
    with db_connect() as db:
        cur = db.execute("DELETE FROM access_keys WHERE id=?", (str(id),))
        revoked = cur.rowcount > 0
    if revoked:
        _search_jobs_revoke_owner("key:" + str(id))
    return revoked


def check_access_key(key):
    """Return the key's record when valid, else None."""
    key = str(key or "").strip()
    if not key.startswith(_KEY_PREFIX) or len(key) > 200:
        return None
    digest = _key_hash(key)
    with db_connect() as db:
        row = db.execute("SELECT id, name, key_hash FROM access_keys WHERE key_hash=?", (digest,)).fetchone()
    if not row or not hmac.compare_digest(row[2], digest):
        return None
    now = time.time()
    if now - _key_touch.get(row[0], 0) > 60:
        _key_touch[row[0]] = now
        try:
            with db_connect() as db:
                db.execute("UPDATE access_keys SET last_used_at=? WHERE id=?", (now_iso(), row[0]))
        except Exception:
            pass
    return {"id": row[0], "name": row[1]}



def fmt_duration(sec):
    if not sec:
        return ""
    sec = int(sec)
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    if h:
        return f"{h}:{m:02d}:{s:02d}"
    return f"{m}:{s:02d}"


def parse_duration(s):
    """Parse 'HH:MM:SS', 'MM:SS', '12h 30m', list, or seconds-int into seconds."""
    if isinstance(s, list):
        s = s[0] if s else None
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return int(s)
    s = str(s).strip()
    if not s:
        return None
    if re.fullmatch(r"\d+", s):
        return int(s)
    m_hm = re.search(r"(?:(\d+)\s*h(?:ours?|rs?)?)?\s*(?:(\d+)\s*m(?:in(?:ute)?s?)?)?", s, re.I)
    if m_hm and (m_hm.group(1) or m_hm.group(2)) and ":" not in s:
        return int(m_hm.group(1) or 0) * 3600 + int(m_hm.group(2) or 0) * 60
    parts = s.split(":")
    try:
        if len(parts) == 3:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(float(parts[2]))
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(float(parts[1]))
    except Exception:
        return None
    return None


def sanitize_filename(s):
    s = re.sub(r"[\\/:*?\"<>|]", "_", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:180] or "audiobook"


def clean_title(s):
    """Full Length Audiobooks titles look like 'Author - Title Audiobook Free'."""
    s = re.sub(r"\s*Audiobook Free\b", "", s, flags=re.I)
    s = re.sub(r"\s*Audiobook\b", "", s, flags=re.I)
    return s.strip()


def split_author_title(title):
    """Split 'Author – Title' / 'Author - Title' into (author, title)."""
    import html as _html
    title = _html.unescape(title or "")
    m = re.match(r"^(.*?)\s*[–—-]\s*(.+)$", title, re.DOTALL)
    if m:
        author = m.group(1).strip()
        title = clean_title(m.group(2))
        if author and title:
            return author, title
    return "Unknown Author", clean_title(title)


# ---------------------------------------------------------------------------
# Source clients
# ---------------------------------------------------------------------------


html_unescape = html.unescape

def http_get(url, timeout=TIMEOUT):
    # One retry on connection-level errors (transient "Network is unreachable",
    # resets, DNS blips); HTTP errors are real answers and are not retried.
    for attempt in range(2):
        try:
            req = urllib.request.Request(url, headers=HTTP_HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read(), dict(r.headers)
        except urllib.error.HTTPError:
            raise
        except (urllib.error.URLError, OSError):
            if attempt:
                raise
            time.sleep(2)


def http_get_json(url, timeout=TIMEOUT):
    _, body, _ = http_get(url, timeout)
    return json.loads(body)


def _fetch_bytes(url, timeout=TIMEOUT):
    """Fetch bytes, falling back to an unverified context for the one host
    in our sources whose certificate chain is expired (ipaudio7.com)."""
    import ssl as _ssl
    try:
        return http_get(url, timeout)[1]
    except Exception as e:
        if "certificate has expired" in str(e) or "CERTIFICATE_VERIFY_FAILED" in str(e):
            ctx = _ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = _ssl.CERT_NONE
            req = urllib.request.Request(url, headers=HTTP_HEADERS)
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
                return r.read()
        raise


def stream_url_for(book_id):
    """Direct audio stream for a fullaudiobooks book id (cert-valid path)."""
    return "https://fullaudiobooks.com/api/stream/%s/0" % urllib.parse.quote(book_id)


def audioblive_proxy_url(audio_url):
    """Proxy a chapter URL through audiob.live (its own CDN host may be blocked)."""
    if not audio_url:
        return ""
    import base64
    return "https://audiob.live/api/proxy?url=%s" % base64.b64encode(audio_url.encode()).decode()


def _chapter_total_size(url):
    try:
        req = urllib.request.Request(
            url, method="GET",
            headers={**HTTP_HEADERS, "Range": "bytes=0-0"})
        with urllib.request.urlopen(req, timeout=20) as r:
            cr = r.headers.get("Content-Range", "")
            if "/" in cr:
                return int(cr.rsplit("/", 1)[-1])
    except Exception:
        pass
    return None


def _estimate_audioblive_duration(chapter_urls, limit=30):
    """Rough duration estimate from chapter file sizes (128 kb/s MP3)."""
    chapters = [u for u in chapter_urls if u][:limit]
    if not chapters:
        return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        sizes = list(pool.map(_chapter_total_size, chapters))
    sizes = [x for x in sizes if x]
    if not sizes:
        return None
    return int(sum(sizes) * 8 / 128000)


def _estimate_chapter_duration_fast(chapter_urls):
    """Fast duration estimate by probing up to 3 representative chapters (first, middle, last)."""
    chapters = [u for u in chapter_urls if u]
    if not chapters:
        return None
    if len(chapters) <= 3:
        sample = chapters
    else:
        sample = [chapters[0], chapters[len(chapters) // 2], chapters[-1]]
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        sizes = [x for x in pool.map(_chapter_total_size, sample) if x]
    if not sizes:
        return None
    est_total_bytes = (sum(sizes) / len(sizes)) * len(chapters)
    return int(est_total_bytes * 8 / 128000)


def _estimate_irc_duration(size_bytes, filename=""):
    """Estimate audiobook runtime in seconds from IRC file size and optional bitrate hint."""
    if not size_bytes or size_bytes < 512 * 1024:
        return None
    m = re.search(r"\b(32|48|56|64|80|96|112|128|160|192|256|320)\s*k(?:bps|b/s)?\b", filename or "", re.I)
    kbps = int(m.group(1)) if m else 64
    return int(size_bytes * 8 / (kbps * 1000))


def search_fullaudiobooks(q, limit=20):
    url = "https://fullaudiobooks.com/api/library?limit=%d&search=%s" % (
        limit, urllib.parse.quote(q)
    )
    data = http_get_json(url)
    books = data.get("books", [])
    out = []
    for b in books:
        out.append({
            "source": "fullaudiobooks",
            "source_id": b.get("id"),
            "title": b.get("title"),
            "author": b.get("author") or "Unknown Author",
            "narrator": b.get("narrator", ""),
            "duration_sec": parse_duration(b.get("duration")),
            "cover_url": b.get("coverUrl", ""),
            "audio_url": b.get("audioUrl", ""),
            "language": b.get("language", "English"),
            "category": b.get("category", ""),
            "description": "",
        })
    return out


def get_fullaudiobooks_book(id):
    # find by slug-or-id using library search
    data = http_get_json("https://fullaudiobooks.com/api/library?limit=20&search=%s" % urllib.parse.quote(id))
    # The detail endpoint is simpler: try it.
    try:
        d = http_get_json("https://fullaudiobooks.com/api/book/%s" % urllib.parse.quote(id))
        if isinstance(d, dict) and d.get("title"):
            return {
                "source": "fullaudiobooks",
                "source_id": d.get("id", id),
                "title": d.get("title"),
                "author": d.get("author") or "Unknown Author",
                "narrator": d.get("narrator", ""),
                "duration_sec": parse_duration(d.get("duration")),
                "cover_url": d.get("coverUrl", ""),
                "audio_url": d.get("audioUrl", ""),
                "language": d.get("language", "English"),
                "category": d.get("category", ""),
                "description": d.get("description", ""),
            }
    except Exception:
        pass
    # fallback: scan library results
    for b in data.get("books", []):
        if b.get("id") == id or b.get("slug") == id:
            return {
                "source": "fullaudiobooks", "source_id": b.get("id"),
                "title": b.get("title"), "author": b.get("author") or "Unknown Author",
                "narrator": b.get("narrator", ""),
                "duration_sec": parse_duration(b.get("duration")),
                "cover_url": b.get("coverUrl", ""), "audio_url": b.get("audioUrl", ""),
                "language": b.get("language", "English"),
                "category": b.get("category", ""), "description": "",
            }
    return None


def search_audioblive(q, limit=20):
    """Search audiob.live (Full Length Audiobooks) by title."""
    data = http_get_json(
        "https://fulllengthaudiobooks.com/wp-json/wp/v2/posts?search=%s&per_page=%d" % (
            urllib.parse.quote(q), limit
        )
    )
    books = []
    seen = set()
    for p in data:
        title_raw = re.sub(r"<[^>]+>", "", p.get("title", {}).get("rendered", ""))
        author, title = split_author_title(title_raw)
        key = (author.lower(), title.lower())
        if key in seen:
            continue
        seen.add(key)
        # best-effort cover: author initial card from img proxy is too fiddly,
        # so use the post's _embedded featured media if present
        cover = ""
        embedded = p.get("_embedded", {}).get("wp:featuredmedia") or []
        if embedded:
            cover = embedded[0].get("source_url", "")
        books.append({
            "source": "audioblive",
            "source_id": str(p.get("id")),
            "title": title,
            "author": author,
            "narrator": "",
            "duration_sec": None,
            "duration_estimated": False,
            "cover_url": cover,
            "audio_url": "",
            "chapter_urls": [],
            "language": "English",
            "category": "",
            "description": __import__("html").unescape(re.sub(r"<[^>]+>", "", p.get("excerpt", {}).get("rendered", "")))[:600],
        })
    if books:
        def _fill(b):
            try:
                d = get_audioblive_book(b["source_id"])
                if d and d.get("duration_sec"):
                    b["duration_sec"] = d["duration_sec"]
                    b["duration_estimated"] = bool(d.get("duration_estimated"))
            except Exception:
                pass
            return b
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            for _ in pool.map(_fill, books[:10]):
                pass
    return books


def get_audioblive_book(id):
    d = http_get_json("https://fulllengthaudiobooks.com/wp-json/wp/v2/posts/%s" % urllib.parse.quote(str(id)))
    if not isinstance(d, dict):
        return None
    title_raw = re.sub(r"<[^>]+>", "", d.get("title", {}).get("rendered", ""))
    author, title = split_author_title(title_raw)
    # read audio chapter URLs from the content
    content = d.get("content", {}).get("rendered", "")
    chapter_urls = re.findall(r'<source[^>]+src="([^"]+)"', content)
    # fallback: direct mp3 links
    if not chapter_urls:
        chapter_urls = re.findall(r"(https://[^\"'<>]+\.mp3)", content)
    chapter_urls = sorted(set(chapter_urls))
    # vying for cover: featured media
    cover = ""
    embedded = (d.get("_embedded", {}) or {}).get("wp:featuredmedia") or []
    if embedded:
        cover = embedded[0].get("source_url", "")
    if not cover:
        m = re.search(r'<img[^>]+src="([^"]+)"', content)
        if m:
            cover = m.group(1)
    return {
        "source": "audioblive",
        "source_id": str(d.get("id", id)),
        "title": title,
        "author": author,
        "narrator": "",
        "duration_sec": _estimate_audioblive_duration([audioblive_proxy_url(u) for u in chapter_urls]),
        "duration_estimated": True,
        "cover_url": cover,
        "audio_url": "",
        "chapter_urls": chapter_urls,
        "language": "English",
        "category": "",
        "description": __import__("html").unescape(re.sub(r"<[^>]+>", "", content))[:800],
    }


def _golden_audio_url(url):
    """Proxy blocked ipaudio.* hosts through audiob.live; pass direct hosts as-is."""
    if not url:
        return ""
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    if "ipaudio." in host:
        return audioblive_proxy_url(url)
    return url


def _extract_wp_chapters(content):
    raw = re.findall(r'<source[^>]+src="([^"]+\.mp3[^"]*)"', content, re.I)
    if not raw:
        raw = re.findall(r'(https?://[^"\'<>\s]+\.mp3)', content, re.I)
    seen = set()
    ordered = []
    for u in raw:
        u = html.unescape(u.strip())
        if u not in seen:
            seen.add(u)
            ordered.append(u)
    return ordered


def search_goldenaudiobooks(q, limit=20, probe_duration=True):
    """Search goldenaudiobooks.com by post title/author via its WordPress REST API."""
    data = http_get_json(
        "https://goldenaudiobooks.com/wp-json/wp/v2/posts?search=%s&search_columns=post_title&per_page=%d&_embed=1" % (
            urllib.parse.quote(q), limit
        )
    )
    # Require all meaningful query tokens (len >= 3) to appear in title or author
    tokens = [t.lower() for t in re.findall(r"[a-z0-9]+", q, re.I) if len(t) >= 3]
    books = []
    seen = set()
    for p in data:
        title_raw = html.unescape(re.sub(r"<[^>]+>", "", p.get("title", {}).get("rendered", "")))
        author, title = split_author_title(title_raw)
        haystack = f"{title} {author} {title_raw}".lower()
        if tokens and not all(t in haystack for t in tokens):
            continue
        key = (author.lower(), title.lower())
        if key in seen:
            continue
        seen.add(key)
        content = p.get("content", {}).get("rendered", "")
        chapter_urls = _extract_wp_chapters(content)
        cover = ""
        embedded = (p.get("_embedded") or {}).get("wp:featuredmedia") or []
        if embedded:
            cover = embedded[0].get("source_url", "")
        if not cover:
            m = re.search(r'<img[^>]+src="([^"]+)"', content)
            if m:
                cover = m.group(1)
        desc = html.unescape(re.sub(r"<[^>]+>", "", p.get("excerpt", {}).get("rendered", "")))[:600]
        books.append({
            "source": "goldenaudiobooks",
            "source_id": str(p.get("id")),
            "title": title,
            "author": author,
            "narrator": "",
            "duration_sec": None,
            "duration_estimated": False,
            "cover_url": cover,
            "audio_url": "",
            "chapter_urls": chapter_urls,
            "language": "English",
            "category": "",
            "description": desc,
        })
    if books and probe_duration:
        def _fill_golden_dur(b):
            urls = [_golden_audio_url(u) for u in (b.get("chapter_urls") or [])]
            if urls:
                dur = _estimate_chapter_duration_fast(urls)
                if dur:
                    b["duration_sec"] = dur
                    b["duration_estimated"] = True
            return b
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(_fill_golden_dur, books[:12]))
    return books


_orig_search_goldenaudiobooks = search_goldenaudiobooks


def get_goldenaudiobooks_book(id):
    d = http_get_json("https://goldenaudiobooks.com/wp-json/wp/v2/posts/%s?_embed=1" % urllib.parse.quote(str(id)))
    if not isinstance(d, dict):
        return None
    title_raw = html.unescape(re.sub(r"<[^>]+>", "", d.get("title", {}).get("rendered", "")))
    author, title = split_author_title(title_raw)
    content = d.get("content", {}).get("rendered", "")
    chapter_urls = _extract_wp_chapters(content)
    cover = ""
    embedded = (d.get("_embedded") or {}).get("wp:featuredmedia") or []
    if embedded:
        cover = embedded[0].get("source_url", "")
    if not cover:
        m = re.search(r'<img[^>]+src="([^"]+)"', content)
        if m:
            cover = m.group(1)
    return {
        "source": "goldenaudiobooks",
        "source_id": str(d.get("id", id)),
        "title": title,
        "author": author,
        "narrator": "",
        "duration_sec": _estimate_audioblive_duration([_golden_audio_url(u) for u in chapter_urls]),
        "duration_estimated": True,
        "cover_url": cover,
        "audio_url": "",
        "chapter_urls": chapter_urls,
        "language": "English",
        "category": "",
        "description": _prose_text(content)[:1500],
    }


def _prose_text(content_html):
    """Readable paragraphs from a catalogue page: no tags, no link-only lines, no "Title Audiobook Online" headers."""
    text = html.unescape(re.sub(r"<(?:br|/p|/div|/h\d|/li)[^>]*>", "\n", content_html or "", flags=re.I))
    text = re.sub(r"<[^>]+>", " ", text)
    keep = []
    for line in text.split("\n"):
        line = re.sub(r"\s+", " ", line).strip()
        if not line or re.match(r"^(?:https?://|www\.)\S+$", line):
            continue
        if len(line) < 140 and re.search(r"audio ?book", line, re.I):
            continue
        if len(line) < 25:
            continue
        keep.append(line)
    return "\n".join(keep)


# ---------------------------------------------------------------------------
# LibriVox (via archive.org)
# ---------------------------------------------------------------------------

def search_librivox(q, limit=20, raise_on_error=False):
    def _search(query):
        url = ("https://archive.org/advancedsearch.php?"
               f"q={urllib.parse.quote(query)}"
               "&fl%5B%5D=identifier&fl%5B%5D=title&fl%5B%5D=creator&fl%5B%5D=runtime"
               f"&rows={limit}&output=json")
        try:
            data = http_get_json(url)
            if not isinstance(data, dict):
                raise RuntimeError("Invalid LibriVox response")
            return data.get("response", {}).get("docs", []), None
        except Exception as e:
            return [], e

    docs, err1 = _search('collection:librivoxaudio title:"%s"' % q)
    err2 = None
    if not docs:
        docs, err2 = _search('collection:librivoxaudio %s' % q)
    if not docs and raise_on_error:
        if err2 is not None:
            raise err2
        if err1 is not None:
            raise err1
    books = []
    seen = set()
    for d in docs:
        identifier = d.get("identifier")
        if not identifier or identifier in seen:
            continue
        seen.add(identifier)
        creator = d.get("creator")
        creator = creator[0] if isinstance(creator, list) else (creator or "")
        books.append({
            "source": "librivox",
            "source_id": identifier,
            "title": d.get("title") or "",
            "author": str(creator).strip() or "Unknown Author",
            "narrator": "",
            "duration_sec": parse_duration(d.get("runtime")),
            "cover_url": "https://archive.org/services/img/%s" % urllib.parse.quote(identifier),
            "audio_url": "",
            "chapter_urls": [],
            "language": "English",
            "category": "",
            "description": "",
        })
    return books


_orig_search_librivox = search_librivox


def search_librivox_by_identifier(identifier):
    try:
        url = ("https://archive.org/advancedsearch.php?"
               f"q={urllib.parse.quote('collection:librivoxaudio %s' % identifier)}"
               "&fl%5B%5D=identifier&fl%5B%5D=title&fl%5B%5D=creator&fl%5B%5D=runtime"
               "&rows=10&output=json")
        data = http_get_json(url)
        docs = data.get("response", {}).get("docs", [])
        for d in docs:
            if d.get("identifier") == identifier:
                return d
    except Exception:
        pass
    return None


def get_librivox_book(identifier):
    data = None
    for attempt in range(2):
        try:
            candidate = http_get_json("https://archive.org/metadata/%s" % urllib.parse.quote(identifier))
            if isinstance(candidate, dict) and (candidate.get("metadata") or {}).get("title"):
                data = candidate
                break
        except Exception:
            pass
        time.sleep(1)
    if not data:
        # archive.org metadata is intermittently empty — fall back to the search index
        d = search_librivox_by_identifier(identifier)
        if d:
            creator = d.get("creator")
            creator = creator[0] if isinstance(creator, list) else (creator or "")
            return {
                "source": "librivox",
                "source_id": identifier,
                "title": d.get("title") or "",
                "author": str(creator).strip() or "Unknown Author",
                "narrator": "",
                "duration_sec": parse_duration(d.get("runtime")),
                "cover_url": "",
                "audio_url": "",
                "chapter_urls": [],
                "language": "English",
                "category": "",
                "description": "",
            }
        return {
            "source": "librivox",
            "source_id": identifier,
            "title": identifier,
            "author": "Unknown Author",
            "narrator": "",
            "duration_sec": None,
            "cover_url": "",
            "audio_url": "",
            "chapter_urls": [],
            "language": "English",
            "category": "",
            "description": "",
        }
    md = data.get("metadata", {}) or {}
    files = (data.get("files") or [])
    chapters = sorted((f for f in files if f.get("format") == "VBR MP3"),
                      key=lambda f: f.get("name", ""))
    chapter_urls = ["https://archive.org/download/%s/%s" % (identifier, f.get("name"))
                    for f in chapters]
    jpgs = [f for f in files if f.get("format") == "JPEG"]
    jpgs.sort(key=lambda f: int(f.get("size") or 0), reverse=True)
    cover = "https://archive.org/download/%s/%s" % (identifier, jpgs[0]["name"]) if jpgs else ""
    runtime = md.get("runtime") or ""
    description = re.sub(r"<[^>]+>", " ", str(md.get("description") or ""))
    description = re.sub(r"\s+", " ", description).strip()
    creator = md.get("creator") or ""
    creator = creator[0] if isinstance(creator, list) else creator
    return {
        "source": "librivox",
        "source_id": identifier,
        "title": md.get("title") or "",
        "author": str(creator).strip() or "Unknown Author",
        "narrator": "",
        "duration_sec": parse_duration(runtime),
        "cover_url": cover,
        "audio_url": "",
        "chapter_urls": chapter_urls,
        "language": "English",
        "category": "",
        "description": description[:800],
    }


# ---------------------------------------------------------------------------
# Discover / Browse (popular, trending, new releases, genres across providers)
# ---------------------------------------------------------------------------

_DISCOVER_CACHE = {}
_DISCOVER_CACHE_LOCK = threading.Lock()
DISCOVER_CACHE_TTL = 900  # 15 minutes
DISCOVER_GENRES_TTL = 3600  # 1 hour

DISCOVER_GENRES = [
    {"name": "Fantasy", "full": "Fantasy", "golden": "audio-fantasy", "librivox": "fantasy"},
    {"name": "Science Fiction", "full": "Science Fiction", "golden": "science-fiction-audiobooks", "librivox": "science fiction"},
    {"name": "Mystery", "full": "Mystery", "golden": "mystery", "librivox": "mystery"},
    {"name": "Thriller", "full": "Thriller", "golden": "thriller", "librivox": "thriller"},
    {"name": "Romance", "full": "Romance", "golden": "audiobooks-romance", "librivox": "romance"},
    {"name": "Fiction", "full": "Fiction", "golden": "general-fiction", "librivox": "fiction"},
    {"name": "Suspense", "full": "Suspense", "golden": "suspense", "librivox": "suspense"},
    {"name": "Adventure", "full": "Adventure", "golden": "adventure", "librivox": "adventure"},
    {"name": "Horror", "full": "Horror", "golden": "horror", "librivox": "horror"},
    {"name": "History", "full": "History", "golden": "history", "librivox": "history"},
    {"name": "Historical Fiction", "full": "Historical", "golden": "historical-fiction", "librivox": "historical fiction"},
    {"name": "Non-Fiction", "full": "Non-Fiction", "golden": "nonfiction", "librivox": "non-fiction"},
    {"name": "Classic", "full": "Classic", "golden": "classic", "librivox": "classics"},
    {"name": "Crime", "full": "Crime", "golden": "crime-audiobooks", "librivox": "crime"},
    {"name": "Young Adult", "full": "Young Adult", "golden": "teen-and-young-adult", "librivox": "children"},
    {"name": "Humor", "full": "Humor", "golden": "humors", "librivox": "humor"},
    {"name": "Biography", "full": "Biography", "golden": "autobiography-biographies", "librivox": "biography"},
    {"name": "Self-Help", "full": "Self-Help", "golden": "self-help", "librivox": "self-help"},
    {"name": "Philosophy", "full": "Philosophy", "golden": "", "librivox": "philosophy"},
    {"name": "Poetry", "full": "Poetry", "golden": "", "librivox": "poetry"},
]


def _discover_cache_get(key, ttl=DISCOVER_CACHE_TTL):
    now = time.monotonic()
    with _DISCOVER_CACHE_LOCK:
        entry = _DISCOVER_CACHE.get(key)
        if entry and (now - entry[0]) < ttl:
            return entry[1]
    return None


def _discover_cache_set(key, val):
    with _DISCOVER_CACHE_LOCK:
        _DISCOVER_CACHE[key] = (time.monotonic(), val)
        if len(_DISCOVER_CACHE) > 200:
            oldest = sorted(_DISCOVER_CACHE.items(), key=lambda kv: kv[1][0])[:50]
            for k, _ in oldest:
                _DISCOVER_CACHE.pop(k, None)
    return val


def _discover_cache_clear():
    with _DISCOVER_CACHE_LOCK:
        _DISCOVER_CACHE.clear()


def _fmt_count(n):
    try:
        n = int(n)
    except (TypeError, ValueError):
        return ""
    if n <= 0:
        return ""
    if n >= 1_000_000:
        v = f"{n / 1_000_000:.1f}".rstrip("0").rstrip(".")
        return f"{v}M"
    if n >= 1_000:
        v = f"{n / 1_000:.1f}".rstrip("0").rstrip(".")
        return f"{v}K"
    return str(n)


def _lookup_genre_entry(genre):
    g = (genre or "").strip().lower()
    if not g:
        return None
    for entry in DISCOVER_GENRES:
        if (entry["name"].lower() == g or entry["full"].lower() == g or
                entry["golden"].lower() == g or entry["librivox"].lower() == g):
            return entry
    return None


def _fullaudiobooks_categories(refresh=False):
    key = "genres:fullaudiobooks"
    if not refresh:
        cached = _discover_cache_get(key, ttl=DISCOVER_GENRES_TTL)
        if cached is not None:
            return cached
    data = http_get_json("https://fullaudiobooks.com/api/categories")
    cats = []
    for c in data.get("categories", []):
        name = (c.get("name") or "").strip()
        count = int(c.get("count") or 0)
        if name and count > 0:
            cats.append({"name": name, "count": count})
    cats.sort(key=lambda x: x["count"], reverse=True)
    return _discover_cache_set(key, cats[:30])


def _goldenaudiobooks_categories(refresh=False):
    key = "genres:goldenaudiobooks"
    if not refresh:
        cached = _discover_cache_get(key, ttl=DISCOVER_GENRES_TTL)
        if cached is not None:
            return cached
    data = http_get_json(
        "https://goldenaudiobooks.com/wp-json/wp/v2/categories?per_page=50&orderby=count&order=desc"
    )
    cats = []
    skip_slugs = {"uncategorized", "other", "bestsellers"}
    for c in data:
        slug = (c.get("slug") or "").strip().lower()
        name = html.unescape((c.get("name") or "").strip())
        count = int(c.get("count") or 0)
        cid = c.get("id")
        if not name or not cid or count <= 0:
            continue
        cats.append({"id": cid, "name": name, "slug": slug, "count": count, "hidden": slug in skip_slugs})
    return _discover_cache_set(key, cats)


def _parse_fullaudiobooks_item(b, stat=""):
    return {
        "source": "fullaudiobooks",
        "source_id": b.get("id"),
        "title": b.get("title") or "",
        "author": b.get("author") or "Unknown Author",
        "narrator": b.get("narrator", ""),
        "duration_sec": parse_duration(b.get("duration")),
        "duration_estimated": False,
        "cover_url": b.get("coverUrl", ""),
        "audio_url": b.get("audioUrl", ""),
        "chapter_urls": [],
        "language": b.get("language", "English"),
        "category": b.get("category", ""),
        "description": "",
        "stat": stat,
    }


def _fullaudiobooks_pop_score(b):
    streams = int(b.get("streamCount") or 0) + int(b.get("playCount") or 0)
    clicks = int(b.get("clickCount") or 0)
    return streams * 3 + clicks


def _fullaudiobooks_stat(b, shelf):
    streams = int(b.get("streamCount") or 0) + int(b.get("playCount") or 0)
    clicks = int(b.get("clickCount") or 0)
    if shelf == "new":
        pub = str(b.get("publishedAt") or "")
        return pub[:10] if len(pub) >= 10 else ""
    if streams > 0:
        return f"{_fmt_count(streams)} streams"
    if clicks > 0:
        return f"{_fmt_count(clicks)} views"
    return ""


def discover_fullaudiobooks(shelf="popular", genre="", limit=20, refresh=False):
    entry = _lookup_genre_entry(genre)
    cat = (entry["full"] if entry else genre).strip()
    cache_key = f"disc:full:{shelf}:{cat.lower()}:{limit}"
    if not refresh:
        cached = _discover_cache_get(cache_key)
        if cached is not None:
            return cached

    if shelf == "popular" and not cat:
        # Full Audiobooks' own "Most Popular" ranks recent library items by streamCount*3 + clickCount
        raw_key = "disc:full:raw500"
        books_raw = None if refresh else _discover_cache_get(raw_key)
        if books_raw is None:
            data = http_get_json("https://fullaudiobooks.com/api/library?limit=500&page=1")
            books_raw = data.get("books", [])
            _discover_cache_set(raw_key, books_raw)
        ranked = sorted(books_raw, key=_fullaudiobooks_pop_score, reverse=True)
        out = [_parse_fullaudiobooks_item(b, _fullaudiobooks_stat(b, "popular")) for b in ranked[:limit]]
        return _discover_cache_set(cache_key, out)

    if cat:
        fetch_n = max(limit, 80) if shelf != "new" else limit
        url = "https://fullaudiobooks.com/api/library?limit=%d&page=1&category=%s" % (
            fetch_n, urllib.parse.quote(cat)
        )
        data = http_get_json(url)
        books_raw = data.get("books", [])
        if shelf != "new":
            books_raw = sorted(books_raw, key=_fullaudiobooks_pop_score, reverse=True)
        out = [_parse_fullaudiobooks_item(b, _fullaudiobooks_stat(b, shelf)) for b in books_raw[:limit]]
        return _discover_cache_set(cache_key, out)

    # New releases (default API ordering is publishedAt desc)
    url = "https://fullaudiobooks.com/api/library?limit=%d&page=1" % limit
    data = http_get_json(url)
    out = [_parse_fullaudiobooks_item(b, _fullaudiobooks_stat(b, "new")) for b in data.get("books", [])[:limit]]
    return _discover_cache_set(cache_key, out)


def _parse_golden_wp_post(p, stat=""):
    title_raw = html.unescape(re.sub(r"<[^>]+>", "", (p.get("title") or {}).get("rendered", "")))
    author, title = split_author_title(title_raw)
    content = (p.get("content") or {}).get("rendered", "")
    chapter_urls = _extract_wp_chapters(content)
    cover = ""
    embedded = (p.get("_embedded") or {}).get("wp:featuredmedia") or []
    if embedded:
        cover = embedded[0].get("source_url", "")
    if not cover:
        m = re.search(r'<img[^>]+src="([^"]+)"', content)
        if m:
            cover = m.group(1)
    desc = html.unescape(re.sub(r"<[^>]+>", "", (p.get("excerpt") or {}).get("rendered", "")))[:600]
    return {
        "source": "goldenaudiobooks",
        "source_id": str(p.get("id")),
        "title": title,
        "author": author,
        "narrator": "",
        "duration_sec": None,
        "duration_estimated": False,
        "cover_url": cover,
        "audio_url": "",
        "chapter_urls": chapter_urls,
        "language": "English",
        "category": "",
        "description": desc,
        "stat": stat,
    }


def _resolve_golden_category_id(genre, refresh=False):
    if not genre:
        return None
    if str(genre).isdigit():
        return int(genre)
    entry = _lookup_genre_entry(genre)
    target_slug = (entry["golden"] if entry else "").lower()
    if entry and not target_slug:
        return None
    cats = _goldenaudiobooks_categories(refresh=refresh)
    g_low = genre.strip().lower()
    for c in cats:
        if target_slug and c["slug"] == target_slug:
            return c["id"]
        if c["slug"] == g_low or c["name"].lower() == g_low:
            return c["id"]
    for c in cats:
        if g_low in c["name"].lower() or g_low in c["slug"]:
            return c["id"]
    return None


def discover_goldenaudiobooks(shelf="popular", genre="", limit=20, refresh=False):
    cache_key = f"disc:golden:{shelf}:{(genre or '').lower()}:{limit}"
    if not refresh:
        cached = _discover_cache_get(cache_key)
        if cached is not None:
            return cached

    params = [f"per_page={limit}", "_embed=1"]
    stat_label = ""
    if genre:
        cat_id = _resolve_golden_category_id(genre, refresh=refresh)
        if not cat_id:
            return _discover_cache_set(cache_key, [])
        params.append(f"categories={cat_id}")
    elif shelf == "popular":
        bestseller_id = _resolve_golden_category_id("bestsellers", refresh=refresh) or 6
        params.append(f"categories={bestseller_id}")
        stat_label = "Bestseller"

    url = "https://goldenaudiobooks.com/wp-json/wp/v2/posts?" + "&".join(params)
    data = http_get_json(url)
    books = []
    seen = set()
    for p in data:
        pub = str(p.get("date") or "")
        st = stat_label or (pub[:10] if shelf == "new" and len(pub) >= 10 else "")
        b = _parse_golden_wp_post(p, stat=st)
        key = (b["author"].lower(), b["title"].lower())
        if key in seen:
            continue
        seen.add(key)
        books.append(b)
    return _discover_cache_set(cache_key, books)


def discover_librivox(shelf="popular", genre="", limit=20, refresh=False):
    entry = _lookup_genre_entry(genre)
    subj = (entry["librivox"] if entry else genre).strip()
    cache_key = f"disc:librivox:{shelf}:{subj.lower()}:{limit}"
    if not refresh:
        cached = _discover_cache_get(cache_key)
        if cached is not None:
            return cached

    q = "collection:librivoxaudio AND mediatype:audio"
    if subj:
        safe_subj = subj.replace('"', "")
        q += f' AND subject:"{safe_subj}"'

    if shelf == "new":
        sort_param = "publicdate+desc"
    elif shelf == "trending":
        sort_param = "week+desc"
    else:
        sort_param = "downloads+desc"

    url = (
        "https://archive.org/advancedsearch.php?"
        f"q={urllib.parse.quote(q)}"
        "&fl%5B%5D=identifier&fl%5B%5D=title&fl%5B%5D=creator&fl%5B%5D=runtime"
        "&fl%5B%5D=downloads&fl%5B%5D=week&fl%5B%5D=publicdate"
        f"&sort%5B%5D={sort_param}&rows={limit}&output=json"
    )
    data = http_get_json(url)
    docs = data.get("response", {}).get("docs", [])
    books = []
    seen = set()
    for d in docs:
        identifier = d.get("identifier")
        if not identifier or identifier in seen:
            continue
        seen.add(identifier)
        creator = d.get("creator")
        creator = creator[0] if isinstance(creator, list) else (creator or "")
        stat = ""
        if shelf == "new":
            pub = str(d.get("publicdate") or "")
            stat = pub[:10] if len(pub) >= 10 else ""
        elif shelf == "trending":
            wk = _fmt_count(d.get("week"))
            stat = f"{wk} this week" if wk else ""
        else:
            dl = _fmt_count(d.get("downloads"))
            stat = f"{dl} downloads" if dl else ""
        books.append({
            "source": "librivox",
            "source_id": identifier,
            "title": d.get("title") or "",
            "author": str(creator).strip() or "Unknown Author",
            "narrator": "",
            "duration_sec": parse_duration(d.get("runtime")),
            "duration_estimated": False,
            "cover_url": "https://archive.org/services/img/%s" % urllib.parse.quote(identifier),
            "audio_url": "",
            "chapter_urls": [],
            "language": "English",
            "category": subj or "",
            "description": "",
            "stat": stat,
        })
    return _discover_cache_set(cache_key, books)


def get_discover_genres(source="all", refresh=False):
    source = (str(source or "all").strip().lower() or "all")
    if source in ("fullaudiobooks", "goldenaudiobooks"):
        now = _discover_now()
        if not refresh:
            cached = _discover_genres_disk_get(source, now)
            if cached:
                return cached
        try:
            if source == "fullaudiobooks":
                cats = _fullaudiobooks_categories(refresh=refresh)
                out = [{"name": c["name"], "count": c["count"]} for c in cats] if cats else []
            else:
                cats = [c for c in _goldenaudiobooks_categories(refresh=refresh) if not c.get("hidden")]
                out = [{"name": c["name"], "count": c["count"]} for c in cats[:30]] if cats else []
            if out:
                _discover_genres_disk_set(source, out, now)
                return out
        except Exception:
            stale = _discover_genres_disk_get(source, now, allow_stale=True)
            if stale:
                return stale
    return [{"name": g["name"]} for g in DISCOVER_GENRES]


def _discover_shelf_specs(view, source, genre, limit, enabled):
    if source and source != "all":
        active = [source] if source in ("fullaudiobooks", "goldenaudiobooks", "librivox") else []
    else:
        active = list(enabled)

    shelf_specs = []
    if view == "overview":
        per_shelf = int(limit or 14)
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-popular", "Most Popular", "Most streamed on Full Audiobooks", "fullaudiobooks", "popular", "", per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-popular", "Bestsellers", "Popular bestsellers on Golden Audiobooks", "goldenaudiobooks", "popular", "", per_shelf))
        if "librivox" in active:
            shelf_specs.append(("librivox-popular", "Most Popular All-Time", "Most downloaded on LibriVox", "librivox", "popular", "", per_shelf))
            shelf_specs.append(("librivox-trending", "Trending This Week", "Rising listens on LibriVox", "librivox", "trending", "", per_shelf))
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-new", "New Releases", "Recently added on Full Audiobooks", "fullaudiobooks", "new", "", per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-new", "New Releases", "Recently added on Golden Audiobooks", "goldenaudiobooks", "new", "", per_shelf))
        if "librivox" in active:
            shelf_specs.append(("librivox-new", "New Releases", "Latest recordings on LibriVox", "librivox", "new", "", per_shelf))
    elif view == "popular":
        per_shelf = int(limit or (24 if len(active) == 1 else 16))
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-popular", "Most Popular on Full Audiobooks", "Ranked by streams and views", "fullaudiobooks", "popular", "", per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-popular", "Bestsellers on Golden Audiobooks", "Curated bestsellers shelf", "goldenaudiobooks", "popular", "", per_shelf))
        if "librivox" in active:
            shelf_specs.append(("librivox-popular", "All-Time Popular on LibriVox", "Ranked by total downloads on Archive.org", "librivox", "popular", "", per_shelf))
            shelf_specs.append(("librivox-trending", "Trending This Week on LibriVox", "Most downloaded in the last 7 days", "librivox", "trending", "", per_shelf))
    elif view == "new":
        per_shelf = int(limit or (24 if len(active) == 1 else 16))
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-new", "New on Full Audiobooks", "Latest additions", "fullaudiobooks", "new", "", per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-new", "New on Golden Audiobooks", "Latest posts", "goldenaudiobooks", "new", "", per_shelf))
        if "librivox" in active:
            shelf_specs.append(("librivox-new", "New on LibriVox", "Latest volunteer recordings", "librivox", "new", "", per_shelf))
    elif view == "trending":
        per_shelf = int(limit or 24)
        if "librivox" in active:
            shelf_specs.append(("librivox-trending", "Trending This Week on LibriVox", "Most downloaded in the last 7 days", "librivox", "trending", "", per_shelf))
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-popular", "Hot on Full Audiobooks", "Most streamed recent releases", "fullaudiobooks", "popular", "", per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-popular", "Bestsellers on Golden Audiobooks", "Top bestsellers", "goldenaudiobooks", "popular", "", per_shelf))
    elif view == "genre":
        g = (genre or "Fantasy").strip()
        per_shelf = int(limit or (24 if len(active) == 1 else 14))
        if "fullaudiobooks" in active:
            shelf_specs.append(("full-genre", f"{g} on Full Audiobooks", "Most popular in genre", "fullaudiobooks", "popular", g, per_shelf))
        if "goldenaudiobooks" in active:
            shelf_specs.append(("golden-genre", f"{g} on Golden Audiobooks", "Category picks", "goldenaudiobooks", "popular", g, per_shelf))
        if "librivox" in active:
            shelf_specs.append(("librivox-genre", f"{g} on LibriVox", "Most downloaded in subject", "librivox", "popular", g, per_shelf))
    return active, shelf_specs


def build_discover_response(view="overview", source="all", genre="", limit=None, refresh=False, show_owned=False):
    if refresh:
        _discover_cache_clear()
    s = get_settings()
    src_cfg = s.get("sources") or {}
    enabled = [
        name for name in ("fullaudiobooks", "goldenaudiobooks", "librivox")
        if src_cfg.get(name, True)
    ]
    _, shelf_specs = _discover_shelf_specs(view, source, genre, limit, enabled)

    owned = owned_index()
    hidden = [0]

    def _run_spec(spec):
        sid, title, subtitle, src, sh, g, lim = spec
        # Ask for some spare so a shelf stays full after owned books are taken out.
        want = min(48, lim + 12) if owned else lim
        if src == "fullaudiobooks":
            books = discover_fullaudiobooks(sh, g, want, refresh=refresh)
        elif src == "goldenaudiobooks":
            books = discover_goldenaudiobooks(sh, g, want, refresh=refresh)
        elif src == "librivox":
            books = discover_librivox(sh, g, want, refresh=refresh)
        else:
            books = []
        books = [b for b in books if is_audiobook_candidate(b)]
        if owned and show_owned:
            # Checking view: keep owned books but say which ones would normally be hidden.
            books = [{**b, "in_library": is_owned(b, owned)} for b in books[:lim]]
            hidden[0] += sum(1 for b in books if b["in_library"])
        elif owned:
            flags = [is_owned(b, owned) for b in books]
            hidden[0] += sum(flags[:lim])
            books = [b for b, mine in zip(books, flags) if not mine]
        books = books[:lim]
        return {
            "id": sid,
            "title": title,
            "subtitle": subtitle,
            "source": src,
            "view": sh,
            "genre": g,
            "books": books,
        }

    shelves = []
    errors = {}
    if shelf_specs:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(shelf_specs))) as pool:
            futs = [(spec, pool.submit(_run_spec, spec)) for spec in shelf_specs]
            for spec, fut in futs:
                try:
                    res = fut.result()
                    if res["books"]:
                        shelves.append(res)
                except Exception as e:
                    errors[spec[3]] = _sanitize_public_error(e)

    return {
        "view": view,
        "source": source or "all",
        "genre": genre or "",
        "enabled_sources": enabled,
        "irc_enabled": bool(src_cfg.get("irc", True)),
        "shelves": shelves,
        "errors": errors,
        "owned_hidden": hidden[0],
        "owned_checked": bool(owned),
    }


# ---------------------------------------------------------------------------
# Durable daily Discover cache (atomic snapshots, stale-while-refresh, prewarm)
# ---------------------------------------------------------------------------

DISCOVER_SNAPSHOT_TTL = 24 * 3600  # 24 hours
DISCOVER_RETRY_BASE = 60.0
DISCOVER_RETRY_MAX = 3600.0
DISCOVER_MAX_SNAPSHOTS = 48
DISCOVER_MAX_RECORDS = 1200
DISCOVER_SCHEDULER_TICK = 60.0
DISCOVER_OBSERVED_MAX_AGE = 7 * 24 * 3600
DISCOVER_OBSERVED_PREWARM_CAP = 10
DISCOVER_POOL_WORKERS = 2

_discover_store_lock = threading.RLock()
_discover_entries = {}       # key -> entry dict
_discover_records = {}       # "source:source_id" -> {"record": dict, "at": float}
_discover_inflight = {}      # key -> {"mode": "full"|"owned", "rerun_full": bool, "done_ev": Event}
_discover_loaded_dir = None
_discover_pool = None
_discover_pool_lock = threading.Lock()
_discover_sched_stop = threading.Event()
_discover_sched_thread = None


def _discover_now():
    return time.time()


def _discover_cache_dir():
    return CONFIG_DIR / "discover_cache"


def _discover_snapshots_dir():
    return _discover_cache_dir() / "snapshots"


def _discover_records_path():
    return _discover_cache_dir() / "records.json"


def _discover_genres_path():
    return _discover_cache_dir() / "genres.json"


def _get_discover_pool():
    global _discover_pool
    with _discover_pool_lock:
        if _discover_pool is None:
            _discover_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=DISCOVER_POOL_WORKERS,
                thread_name_prefix="reverb-discover",
            )
        return _discover_pool


def _discover_genres_disk_get(source, now, allow_stale=False):
    p = _discover_genres_path()
    try:
        if not p.exists():
            return None
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            p.unlink(missing_ok=True)
            return None
        entry = data.get(source)
        if not isinstance(entry, dict) or not isinstance(entry.get("genres"), list):
            return None
        updated_at = float(entry.get("updated_at") or 0.0)
        if allow_stale or (now - updated_at) < DISCOVER_SNAPSHOT_TTL:
            return entry["genres"]
    except Exception:
        try:
            p.unlink(missing_ok=True)
        except Exception:
            pass
    return None


def _discover_genres_disk_set(source, genres, now):
    p = _discover_genres_path()
    with _discover_store_lock:
        data = {}
        try:
            if p.exists():
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    data = raw
        except Exception:
            data = {}
        data[source] = {"updated_at": round(float(now), 3), "genres": genres}
        try:
            _write_json_atomic(p, data)
        except Exception as e:
            logging.warning("Could not persist discover genres cache: %s", e)


def _discover_scope_info(settings=None):
    s = settings if settings is not None else get_settings()
    src_cfg = s.get("sources") or {}
    enabled = [
        name for name in ("fullaudiobooks", "goldenaudiobooks", "librivox")
        if src_cfg.get(name, True)
    ]
    abs_cfg = dict(s.get("audiobookshelf") or {})
    abs_key = _abs_scope_key(abs_cfg)
    abs_enabled = bool(abs_key)
    abs_scope = abs_key or "none"
    sources_scope = ",".join(enabled)
    scope_id = hashlib.sha256(f"v1|{sources_scope}|{abs_scope}".encode("utf-8")).hexdigest()[:16]
    return {
        "scope_id": scope_id,
        "enabled": enabled,
        "abs_enabled": abs_enabled,
        "abs_scope": abs_scope,
        "abs_cfg": abs_cfg,
        "irc_enabled": bool(src_cfg.get("irc", True)),
    }


def _discover_normalize_params(view="overview", source="all", genre="", limit=None):
    view = str(view or "overview").strip().lower() or "overview"
    if view not in ("overview", "popular", "new", "trending", "genre"):
        view = "overview"
    source = str(source or "all").strip().lower() or "all"
    genre = str(genre or "").strip() if view == "genre" else ""
    if view == "genre" and not genre:
        genre = "Fantasy"
    if limit is not None:
        try:
            limit = max(4, min(48, int(limit)))
        except (TypeError, ValueError):
            limit = None
    return view, source, genre, limit


def _discover_entry_key(scope_id, view, source, genre, limit):
    raw = f"{scope_id}|{view}|{source}|{genre.lower()}|{'' if limit is None else int(limit)}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _discover_clean_book_for_store(b):
    out = {k: v for k, v in b.items() if k not in ("_in_library", "in_library")}
    return out


def _discover_record_key(source, source_id):
    return f"{str(source or '').strip()}:{str(source_id or '').strip()}"


def _discover_validate_entry(data):
    if not isinstance(data, dict) or data.get("schema") != 1:
        return False
    if not isinstance(data.get("key"), str) or not re.match(r"^[a-f0-9]{16,32}$", data["key"]):
        return False
    if not isinstance(data.get("scope_id"), str) or not isinstance(data.get("variant"), dict):
        return False
    if not isinstance(data.get("raw_shelves"), list):
        return False
    if data.get("updated_at") is not None and not isinstance(data.get("updated_at"), (int, float)):
        return False
    if not isinstance(data.get("errors") or {}, dict):
        return False
    return True


def _discover_index_books_locked(raw_shelves, now):
    changed = False
    for sh in raw_shelves or []:
        if not isinstance(sh, dict):
            continue
        for b in sh.get("books") or []:
            if not isinstance(b, dict):
                continue
            src = str(b.get("source") or "").strip()
            sid = str(b.get("source_id") or "").strip()
            if not src or not sid:
                continue
            clean = _discover_clean_book_for_store(b)
            if not is_audiobook_candidate(clean):
                continue
            _discover_records[_discover_record_key(src, sid)] = {
                "at": round(float(now), 3),
                "record": clean,
            }
            changed = True
    if len(_discover_records) > DISCOVER_MAX_RECORDS:
        overflow = len(_discover_records) - DISCOVER_MAX_RECORDS
        oldest = sorted(_discover_records.items(), key=lambda kv: float((kv[1] or {}).get("at") or 0.0))[:overflow]
        for k, _ in oldest:
            _discover_records.pop(k, None)
        changed = True
    return changed


def _discover_persist_records_locked():
    try:
        payload = {"schema": 1, "records": _discover_records}
        _write_json_atomic(_discover_records_path(), payload)
    except Exception as e:
        logging.warning("Could not persist discover book records: %s", e)


def _discover_persist_entry_locked(entry):
    sdir = _discover_snapshots_dir()
    sdir.mkdir(parents=True, exist_ok=True)
    path = sdir / f"{entry['key']}.json"
    try:
        _write_json_atomic(path, entry)
    except Exception as e:
        logging.warning("Could not persist discover snapshot %s: %s", entry.get("key"), e)
    # Enforce bounded retention on memory and disk
    if len(_discover_entries) > DISCOVER_MAX_SNAPSHOTS:
        overflow = len(_discover_entries) - DISCOVER_MAX_SNAPSHOTS
        evictable = [
            (k, e) for k, e in _discover_entries.items()
            if k != entry["key"] and k not in _discover_inflight
        ]
        evictable.sort(key=lambda kv: float((kv[1] or {}).get("last_accessed_at") or (kv[1] or {}).get("updated_at") or 0.0))
        for k, _ in evictable[:overflow]:
            _discover_entries.pop(k, None)
            try:
                (sdir / f"{k}.json").unlink(missing_ok=True)
            except Exception:
                pass


def _discover_ensure_loaded():
    global _discover_loaded_dir
    target_dir = str(CONFIG_DIR.resolve())
    with _discover_store_lock:
        if _discover_loaded_dir == target_dir:
            return
        _discover_entries.clear()
        _discover_records.clear()
        _discover_loaded_dir = target_dir
        sdir = _discover_snapshots_dir()
        if sdir.is_dir():
            for p in sorted(sdir.glob("*.json")):
                try:
                    raw = json.loads(p.read_text(encoding="utf-8"))
                    if not _discover_validate_entry(raw):
                        raise ValueError("invalid discover snapshot schema")
                    if raw["key"] != p.stem:
                        raise ValueError("discover snapshot key mismatch")
                    if raw.get("updated_at") is not None and raw.get("catalogue_updated_at") is None:
                        raw["catalogue_updated_at"] = raw["updated_at"]
                    _discover_entries[raw["key"]] = raw
                except Exception as e:
                    logging.warning("Ignoring corrupt discover cache file %s: %s", p.name, e)
                    try:
                        p.unlink(missing_ok=True)
                    except Exception:
                        pass
            # Enforce bounded retention if disk has more than max
            if len(_discover_entries) > DISCOVER_MAX_SNAPSHOTS:
                overflow = len(_discover_entries) - DISCOVER_MAX_SNAPSHOTS
                oldest = sorted(
                    _discover_entries.items(),
                    key=lambda kv: float((kv[1] or {}).get("last_accessed_at") or (kv[1] or {}).get("updated_at") or 0.0),
                )[:overflow]
                for k, _ in oldest:
                    _discover_entries.pop(k, None)
                    try:
                        (sdir / f"{k}.json").unlink(missing_ok=True)
                    except Exception:
                        pass
        # Load persisted discover book records (recover gracefully from corrupt file)
        rpath = _discover_records_path()
        records_corrupt = False
        if rpath.exists():
            try:
                raw_rec = json.loads(rpath.read_text(encoding="utf-8"))
                recs = raw_rec.get("records") if isinstance(raw_rec, dict) else None
                if not isinstance(recs, dict):
                    raise ValueError("invalid discover records schema")
                for k, v in recs.items():
                    if isinstance(k, str) and isinstance(v, dict) and isinstance(v.get("record"), dict):
                        _discover_records[k] = v
            except Exception as e:
                logging.warning("Resetting corrupt discover records cache: %s", e)
                records_corrupt = True
                try:
                    rpath.unlink(missing_ok=True)
                except Exception:
                    pass
        # Backfill records from any valid loaded snapshots (e.g. if records.json was missing or corrupt)
        rebuilt = False
        for entry in _discover_entries.values():
            ts = float(entry.get("updated_at") or entry.get("last_accessed_at") or 0.0)
            for sh in entry.get("raw_shelves") or []:
                for b in (sh.get("books") or []):
                    if not isinstance(b, dict):
                        continue
                    rk = _discover_record_key(b.get("source"), b.get("source_id"))
                    if rk not in _discover_records:
                        clean = _discover_clean_book_for_store(b)
                        if clean.get("source") and clean.get("source_id") and is_audiobook_candidate(clean):
                            _discover_records[rk] = {"at": ts, "record": clean}
                            rebuilt = True
        if (rebuilt or records_corrupt) and _discover_records:
            _discover_persist_records_locked()


def _discover_reset_state(clear_disk=False):
    """Clear in-memory discover cache state (used in tests to simulate restart)."""
    global _discover_loaded_dir
    with _discover_store_lock:
        _discover_entries.clear()
        _discover_records.clear()
        _discover_inflight.clear()
        _discover_loaded_dir = None
    _discover_cache_clear()
    if clear_disk:
        shutil.rmtree(_discover_cache_dir(), ignore_errors=True)


def _discover_record_get(source, id):
    """Lookup a persisted Discover book record by (source, id) across restarts."""
    _discover_ensure_loaded()
    rk = _discover_record_key(source, id)
    with _discover_store_lock:
        item = _discover_records.get(rk)
        if isinstance(item, dict) and isinstance(item.get("record"), dict):
            return dict(item["record"])
    return None


def _discover_next_updated_at(prev_updated_at, now):
    now_f = round(float(now), 3)
    if prev_updated_at is not None:
        prev_f = round(float(prev_updated_at), 3)
        if now_f <= prev_f:
            return round(prev_f + 0.001, 3)
    return now_f


def _discover_error_summary(errors):
    if not errors:
        return None
    parts = []
    for src, msg in errors.items():
        label = _SOURCE_LABELS.get(src, src)
        clean = _sanitize_public_error(msg)
        parts.append(f"{label}: {clean}")
    return "; ".join(parts)[:240]


def _discover_catalogue_age_stale(entry, now):
    """True when the snapshot has never fetched catalogues or its last catalogue fetch is >= 24h old."""
    if not entry or entry.get("updated_at") is None:
        return True
    cat_ts = entry.get("catalogue_updated_at")
    if cat_ts is None:
        cat_ts = entry.get("updated_at")
    return (float(now) - float(cat_ts)) >= DISCOVER_SNAPSHOT_TTL


def _discover_call_owned_index(refresh=False, cfg=None, raise_on_error=False):
    if owned_index is _orig_owned_index:
        return owned_index(refresh=refresh, cfg=cfg, raise_on_error=raise_on_error)
    try:
        return owned_index(refresh=refresh)
    except TypeError:
        return owned_index()


def _discover_peek_fresh_mem_owned(scope_info, updated_at):
    """Non-blocking peek of in-memory owned index for exact scope without acquiring _owned_lock."""
    if not scope_info.get("abs_enabled"):
        return None
    abs_scope = scope_info.get("abs_scope") or ""
    if not abs_scope or abs_scope == "none":
        return None
    return _owned_peek_for_scope(abs_scope, now=time.time(), min_at=updated_at)


def _discover_project_response(entry, view, source, genre, scope_info, show_owned, now, is_refreshing):
    has_good = bool(entry and entry.get("updated_at") is not None)
    updated_at = entry.get("updated_at") if has_good else None
    age_stale = _discover_catalogue_age_stale(entry, now)
    owned_stale = bool(entry and entry.get("owned_stale"))
    is_stale = age_stale or owned_stale

    raw_shelves = (entry.get("raw_shelves") or []) if entry else []
    mem_owned = _discover_peek_fresh_mem_owned(scope_info, updated_at) if has_good else None
    owned_checked = True if mem_owned is not None else bool(entry and entry.get("owned_checked"))

    visible_shelves = []
    hidden_count = 0
    for sh in raw_shelves:
        if not isinstance(sh, dict):
            continue
        lim = int(sh.get("limit") or 14)
        raw_books = sh.get("books") or []
        if mem_owned is not None:
            flags = [bool(is_owned(b, mem_owned)) for b in raw_books]
        else:
            flags = [bool(b.get("_in_library")) for b in raw_books]
        if owned_checked and show_owned:
            books = [
                {**_discover_clean_book_for_store(b), "in_library": mine}
                for b, mine in zip(raw_books[:lim], flags[:lim])
            ]
            hidden_count += sum(1 for b in books if b["in_library"])
        elif owned_checked:
            hidden_count += sum(1 for mine in flags[:lim] if mine)
            books = [
                _discover_clean_book_for_store(b)
                for b, mine in zip(raw_books, flags)
                if not mine
            ][:lim]
        else:
            books = [_discover_clean_book_for_store(b) for b in raw_books[:lim]]
        if books:
            visible_shelves.append({
                "id": sh.get("id", ""),
                "title": sh.get("title", ""),
                "subtitle": sh.get("subtitle", ""),
                "source": sh.get("source", ""),
                "view": sh.get("view", ""),
                "genre": sh.get("genre", ""),
                "books": books,
            })

    return {
        "view": view,
        "source": source,
        "genre": genre if view == "genre" else "",
        "enabled_sources": list(scope_info["enabled"]),
        "irc_enabled": bool(scope_info["irc_enabled"]),
        "shelves": visible_shelves,
        "errors": dict((entry or {}).get("errors") or {}),
        "owned_hidden": hidden_count,
        "owned_checked": owned_checked,
        "cache": {
            "updated_at": updated_at,
            "refreshing": bool(is_refreshing),
            "stale": bool(is_stale),
            "last_error": (entry or {}).get("last_error"),
        },
    }


def _discover_run_refresh_job(key, scope_info, view, source, genre, limit, mode="full", force_upstream=False):
    try:
        while True:
            _discover_execute_build(key, scope_info, view, source, genre, limit, mode=mode, force_upstream=force_upstream)
            with _discover_store_lock:
                inflight = _discover_inflight.get(key)
                if inflight and inflight.get("rerun_full"):
                    inflight["rerun_full"] = False
                    inflight["mode"] = "full"
                    mode = "full"
                    force_upstream = True
                    continue
                if inflight:
                    _discover_inflight.pop(key, None)
                    inflight["done_ev"].set()
                break
    except Exception as e:
        logging.warning("Discover background refresh error: %s", _sanitize_public_error(e))
        with _discover_store_lock:
            inflight = _discover_inflight.pop(key, None)
            if inflight:
                inflight["done_ev"].set()


def _discover_execute_build(key, scope_info, view, source, genre, limit, mode="full", force_upstream=False):
    now = _discover_now()
    with _discover_store_lock:
        prev = dict(_discover_entries.get(key) or {})
    prev_updated_at = prev.get("updated_at")
    has_prev_good = prev_updated_at is not None

    # Fast owned-only re-annotation path (catalogues still fresh, only library/ABS ownership changed)
    if mode == "owned" and has_prev_good and isinstance(prev.get("raw_shelves"), list):
        err_msg = None
        owned = None
        if scope_info.get("abs_enabled"):
            try:
                owned = _discover_call_owned_index(
                    refresh=True,
                    cfg=scope_info.get("abs_cfg"),
                    raise_on_error=True,
                )
            except Exception as e:
                owned = None
                err_msg = _sanitize_public_error(e, default="Audiobookshelf unavailable")
            else:
                if owned is None:
                    err_msg = "Audiobookshelf unavailable"

        now_done = _discover_now()
        with _discover_store_lock:
            cur = dict(_discover_entries.get(key) or prev)
            if cur.get("catalogue_updated_at") is None and cur.get("updated_at") is not None:
                cur["catalogue_updated_at"] = cur["updated_at"]
            if scope_info.get("abs_enabled") and owned is None:
                fails = int(cur.get("consecutive_failures") or 0) + 1
                backoff = min(DISCOVER_RETRY_MAX, DISCOVER_RETRY_BASE * (2 ** (fails - 1)))
                cur["consecutive_failures"] = fails
                cur["next_retry_at"] = round(now_done + backoff, 3)
                cur["owned_stale"] = True
                cur["last_error"] = f"Audiobookshelf: {err_msg or 'Audiobookshelf unavailable'}"[:240]
            else:
                updated_shelves = []
                for sh in cur.get("raw_shelves") or []:
                    if not isinstance(sh, dict):
                        continue
                    new_books = []
                    for b in sh.get("books") or []:
                        if not isinstance(b, dict):
                            continue
                        nb = dict(b)
                        nb["_in_library"] = bool(is_owned(nb, owned)) if owned else False
                        new_books.append(nb)
                    updated_shelves.append({**sh, "books": new_books})
                cur["raw_shelves"] = updated_shelves
                cur["owned_checked"] = bool(owned)
                cur["owned_stale"] = False
                # Advance response updated_at, but preserve catalogue_updated_at so daily catalogue TTL is not postponed.
                cur["updated_at"] = _discover_next_updated_at(cur.get("updated_at"), now_done)
                if not cur.get("errors"):
                    cur["consecutive_failures"] = 0
                    cur["next_retry_at"] = 0.0
                    cur["last_error"] = None
            _discover_entries[key] = cur
            _discover_persist_entry_locked(cur)
        return

    # Full rebuild from enabled catalogues
    if force_upstream:
        _discover_cache_clear()

    _, shelf_specs = _discover_shelf_specs(view, source, genre, limit, scope_info["enabled"])
    owned = None
    abs_error = None
    if scope_info.get("abs_enabled"):
        try:
            owned = _discover_call_owned_index(
                refresh=force_upstream,
                cfg=scope_info.get("abs_cfg"),
                raise_on_error=True,
            )
            if owned is None:
                abs_error = "Audiobookshelf unavailable"
        except Exception as e:
            owned = None
            abs_error = _sanitize_public_error(e, default="Audiobookshelf unavailable")

    prev_had_same_scope_owned = (
        has_prev_good
        and prev.get("abs_scope") == scope_info["abs_scope"]
        and bool(prev.get("owned_checked"))
    )
    prev_owned_map = {}
    if prev_had_same_scope_owned:
        for sh in prev.get("raw_shelves") or []:
            if not isinstance(sh, dict):
                continue
            for b in sh.get("books") or []:
                if not isinstance(b, dict):
                    continue
                bk = (str(b.get("source") or ""), str(b.get("source_id") or ""))
                if bk[0] and bk[1]:
                    prev_owned_map[bk] = bool(b.get("_in_library"))

    def _run_spec(spec):
        sid, title, subtitle, src, sh, g, lim = spec
        want = min(48, lim + 12) if (owned or scope_info.get("abs_enabled")) else lim
        if src == "fullaudiobooks":
            books = discover_fullaudiobooks(sh, g, want, refresh=force_upstream)
        elif src == "goldenaudiobooks":
            books = discover_goldenaudiobooks(sh, g, want, refresh=force_upstream)
        elif src == "librivox":
            books = discover_librivox(sh, g, want, refresh=force_upstream)
        else:
            books = []
        raw_books = []
        for b in books:
            if not is_audiobook_candidate(b):
                continue
            nb = _discover_clean_book_for_store(b)
            if owned is not None:
                nb["_in_library"] = bool(is_owned(nb, owned))
            elif abs_error is not None and prev_had_same_scope_owned:
                bk = (str(nb.get("source") or ""), str(nb.get("source_id") or ""))
                nb["_in_library"] = bool(prev_owned_map.get(bk, False))
            else:
                nb["_in_library"] = False
            raw_books.append(nb)
        return {
            "id": sid,
            "title": title,
            "subtitle": subtitle,
            "source": src,
            "view": sh,
            "genre": g,
            "limit": lim,
            "books": raw_books,
        }

    spec_results = {}
    errors = {}
    succeeded_specs = 0
    failed_specs = 0

    if shelf_specs:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(shelf_specs))) as pool:
            futs = [(spec, pool.submit(_run_spec, spec)) for spec in shelf_specs]
            for spec, fut in futs:
                sid = spec[0]
                src = spec[3]
                try:
                    spec_results[sid] = fut.result()
                    succeeded_specs += 1
                except Exception as e:
                    failed_specs += 1
                    errors[src] = _sanitize_public_error(e)

    prev_shelves_by_id = {}
    if has_prev_good:
        for sh in prev.get("raw_shelves") or []:
            if isinstance(sh, dict) and sh.get("id"):
                prev_shelves_by_id[sh["id"]] = sh

    merged_shelves = []
    for spec in shelf_specs:
        sid = spec[0]
        if sid in spec_results:
            if spec_results[sid]["books"]:
                merged_shelves.append(spec_results[sid])
        elif sid in prev_shelves_by_id:
            # Partial failure: preserve last-good shelf for the failed source
            kept_sh = prev_shelves_by_id[sid]
            if owned is not None:
                re_books = []
                for b in kept_sh.get("books") or []:
                    if isinstance(b, dict):
                        nb = dict(b)
                        nb["_in_library"] = bool(is_owned(nb, owned))
                        re_books.append(nb)
                kept_sh = {**kept_sh, "books": re_books}
            merged_shelves.append(kept_sh)

    now_done = _discover_now()
    err_summary = _discover_error_summary(errors)
    abs_err_summary = f"Audiobookshelf: {abs_error}"[:240] if abs_error else None

    with _discover_store_lock:
        cur = dict(_discover_entries.get(key) or prev)
        cur.setdefault("schema", 1)
        cur["key"] = key
        cur["scope_id"] = scope_info["scope_id"]
        cur["abs_scope"] = scope_info["abs_scope"]
        cur["enabled_sources"] = list(scope_info["enabled"])
        cur["variant"] = {"view": view, "source": source, "genre": genre if view == "genre" else "", "limit": limit}
        cur["last_accessed_at"] = max(float(cur.get("last_accessed_at") or 0.0), round(float(now), 3))

        if failed_specs > 0 and succeeded_specs == 0:
            # Total failure: NEVER replace last-good shelves or claim valid empty state
            fails = int(cur.get("consecutive_failures") or 0) + 1
            backoff = min(DISCOVER_RETRY_MAX, DISCOVER_RETRY_BASE * (2 ** (fails - 1)))
            cur["consecutive_failures"] = fails
            cur["next_retry_at"] = round(now_done + backoff, 3)
            cur["errors"] = errors
            cur["last_error"] = err_summary or abs_err_summary or "Catalogue unavailable"
            if abs_error and has_prev_good:
                cur["owned_stale"] = True
            if not has_prev_good:
                cur["raw_shelves"] = []
                cur["updated_at"] = None
                cur["catalogue_updated_at"] = None
                cur["owned_checked"] = False
            _discover_entries[key] = cur
            _discover_persist_entry_locked(cur)
            return

        if failed_specs > 0 and succeeded_specs > 0:
            # Partial failure: keep merged shelves (fresh + retained last-good), surface errors honestly
            fails = int(cur.get("consecutive_failures") or 0) + 1
            backoff = min(DISCOVER_RETRY_MAX, DISCOVER_RETRY_BASE * (2 ** (fails - 1)))
            cur["raw_shelves"] = merged_shelves
            cur["errors"] = errors
            if abs_err_summary:
                cur["last_error"] = (f"{err_summary}; {abs_err_summary}" if err_summary else abs_err_summary)[:240]
                cur["owned_checked"] = True if prev_had_same_scope_owned else False
                cur["owned_stale"] = True
            else:
                cur["last_error"] = err_summary
                cur["owned_checked"] = bool(owned) if scope_info.get("abs_enabled") else False
                cur["owned_stale"] = False
            cur["consecutive_failures"] = fails
            cur["next_retry_at"] = round(now_done + backoff, 3)
            cur["updated_at"] = _discover_next_updated_at(cur.get("updated_at"), now_done)
            cur["catalogue_updated_at"] = round(float(now_done), 3)
            _discover_entries[key] = cur
            rec_changed = _discover_index_books_locked(merged_shelves, now_done)
            _discover_persist_entry_locked(cur)
            if rec_changed:
                _discover_persist_records_locked()
            return

        # Complete catalogue success (zero failed specs)
        cur["raw_shelves"] = merged_shelves
        cur["errors"] = {}
        cur["updated_at"] = _discover_next_updated_at(cur.get("updated_at"), now_done)
        cur["catalogue_updated_at"] = round(float(now_done), 3)
        if abs_error is not None:
            # Accept healthy catalogue updates while preserving last-good same-scope ownership,
            # surfacing sanitized ABS error and scheduling bounded owned retry.
            fails = int(cur.get("consecutive_failures") or 0) + 1
            backoff = min(DISCOVER_RETRY_MAX, DISCOVER_RETRY_BASE * (2 ** (fails - 1)))
            cur["consecutive_failures"] = fails
            cur["next_retry_at"] = round(now_done + backoff, 3)
            cur["last_error"] = abs_err_summary
            cur["owned_checked"] = True if prev_had_same_scope_owned else False
            cur["owned_stale"] = True
        else:
            cur["last_error"] = None
            cur["consecutive_failures"] = 0
            cur["next_retry_at"] = 0.0
            cur["owned_checked"] = bool(owned)
            cur["owned_stale"] = False
        _discover_entries[key] = cur
        rec_changed = _discover_index_books_locked(merged_shelves, now_done)
        _discover_persist_entry_locked(cur)
        if rec_changed:
            _discover_persist_records_locked()


def _discover_schedule_refresh_locked(key, scope_info, view, source, genre, limit, mode="full", force_upstream=False):
    existing = _discover_inflight.get(key)
    if existing:
        if mode == "full" and existing.get("mode") != "full":
            existing["rerun_full"] = True
        return False
    done_ev = threading.Event()
    _discover_inflight[key] = {"mode": mode, "rerun_full": False, "done_ev": done_ev}
    pool = _get_discover_pool()
    try:
        pool.submit(
            _discover_run_refresh_job,
            key, scope_info, view, source, genre, limit, mode, force_upstream,
        )
    except Exception:
        _discover_inflight.pop(key, None)
        done_ev.set()
        raise
    return True


def get_discover_response(view="overview", source="all", genre="", limit=None, refresh=False, show_owned=False):
    """Serve Discover immediately from durable cache; schedule background builds when cold/stale/refresh."""
    _discover_ensure_loaded()
    scope_info = _discover_scope_info()
    view, source, genre, limit = _discover_normalize_params(view, source, genre, limit)
    key = _discover_entry_key(scope_info["scope_id"], view, source, genre, limit)
    now = _discover_now()

    with _discover_store_lock:
        entry = _discover_entries.get(key)
        if entry is None:
            entry = {
                "schema": 1,
                "key": key,
                "scope_id": scope_info["scope_id"],
                "abs_scope": scope_info["abs_scope"],
                "enabled_sources": list(scope_info["enabled"]),
                "variant": {"view": view, "source": source, "genre": genre if view == "genre" else "", "limit": limit},
                "raw_shelves": [],
                "errors": {},
                "owned_checked": False,
                "owned_stale": False,
                "updated_at": None,
                "catalogue_updated_at": None,
                "last_error": None,
                "consecutive_failures": 0,
                "next_retry_at": 0.0,
                "last_accessed_at": round(float(now), 3),
            }
            _discover_entries[key] = entry
        else:
            entry["last_accessed_at"] = round(float(now), 3)

        has_good = entry.get("updated_at") is not None
        age_stale = _discover_catalogue_age_stale(entry, now)
        owned_stale = bool(entry.get("owned_stale"))
        has_cat_errors = bool(entry.get("errors"))
        next_retry_at = float(entry.get("next_retry_at") or 0.0)
        needs_full = (age_stale or has_cat_errors) and now >= next_retry_at
        needs_owned = owned_stale and not age_stale and not has_cat_errors and has_good and now >= next_retry_at

        if refresh:
            _discover_schedule_refresh_locked(
                key, scope_info, view, source, genre, limit, mode="full", force_upstream=True,
            )
        elif needs_full:
            _discover_schedule_refresh_locked(
                key, scope_info, view, source, genre, limit, mode="full", force_upstream=has_good,
            )
        elif needs_owned:
            _discover_schedule_refresh_locked(
                key, scope_info, view, source, genre, limit, mode="owned", force_upstream=False,
            )

        is_refreshing = key in _discover_inflight
        return _discover_project_response(entry, view, source, genre, scope_info, show_owned, now, is_refreshing)


def discover_wait_inflight(timeout=10.0):
    """Wait until all currently in-flight Discover background builds complete (helper for tests)."""
    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        with _discover_store_lock:
            events = [v["done_ev"] for v in _discover_inflight.values()]
        if not events:
            return True
        rem = max(0.01, deadline - time.monotonic())
        events[0].wait(min(0.1, rem))
    return False


def _discover_on_owned_invalidated():
    """Mark ABS-scoped Discover snapshots for owned recheck without emptying healthy shelves."""
    _discover_ensure_loaded()
    scope_info = _discover_scope_info()
    if not scope_info.get("abs_enabled"):
        return
    with _discover_store_lock:
        for entry in _discover_entries.values():
            if entry.get("abs_scope") == scope_info["abs_scope"] and entry.get("updated_at") is not None:
                entry["owned_stale"] = True
                entry["next_retry_at"] = 0.0


def discover_run_due_refreshes(now=None, include_default=True):
    """Schedule background refreshes for default overview and stale observed variants in current scope."""
    _discover_ensure_loaded()
    scope_info = _discover_scope_info()
    now_t = float(_discover_now() if now is None else now)
    scheduled = []

    with _discover_store_lock:
        candidates = []
        if include_default:
            def_key = _discover_entry_key(scope_info["scope_id"], "overview", "all", "", None)
            candidates.append((def_key, "overview", "all", "", None))

        observed = []
        for k, entry in _discover_entries.items():
            if entry.get("scope_id") != scope_info["scope_id"]:
                continue
            v = entry.get("variant") or {}
            last_acc = float(entry.get("last_accessed_at") or entry.get("updated_at") or 0.0)
            if (now_t - last_acc) <= DISCOVER_OBSERVED_MAX_AGE:
                observed.append((last_acc, k, v))
        observed.sort(key=lambda x: x[0], reverse=True)
        seen_keys = {c[0] for c in candidates}
        for _, k, v in observed[:DISCOVER_OBSERVED_PREWARM_CAP]:
            if k not in seen_keys:
                seen_keys.add(k)
                candidates.append((k, v.get("view", "overview"), v.get("source", "all"), v.get("genre", ""), v.get("limit")))

        for k, view, source, genre, limit in candidates:
            entry = _discover_entries.get(k)
            has_good = bool(entry and entry.get("updated_at") is not None)
            age_stale = _discover_catalogue_age_stale(entry, now_t)
            owned_stale = bool(entry and entry.get("owned_stale"))
            has_cat_errors = bool(entry and entry.get("errors"))
            next_retry_at = float((entry or {}).get("next_retry_at") or 0.0)
            needs_full = (age_stale or has_cat_errors) and now_t >= next_retry_at
            needs_owned = owned_stale and not age_stale and not has_cat_errors and has_good and now_t >= next_retry_at
            if not (needs_full or needs_owned):
                continue
            if entry is None:
                _discover_entries[k] = {
                    "schema": 1,
                    "key": k,
                    "scope_id": scope_info["scope_id"],
                    "abs_scope": scope_info["abs_scope"],
                    "enabled_sources": list(scope_info["enabled"]),
                    "variant": {"view": view, "source": source, "genre": genre if view == "genre" else "", "limit": limit},
                    "raw_shelves": [],
                    "errors": {},
                    "owned_checked": False,
                    "owned_stale": False,
                    "updated_at": None,
                    "catalogue_updated_at": None,
                    "last_error": None,
                    "consecutive_failures": 0,
                    "next_retry_at": 0.0,
                    "last_accessed_at": round(now_t, 3),
                }
            mode = "owned" if needs_owned else "full"
            if _discover_schedule_refresh_locked(
                k, scope_info, view, source, genre, limit, mode=mode, force_upstream=(mode == "full" and has_good),
            ):
                scheduled.append(k)
    return scheduled


def start_discover_background():
    """Start startup prewarm and daily 24h Discover refresh worker thread."""
    global _discover_sched_thread
    _discover_ensure_loaded()
    discover_run_due_refreshes(include_default=True)
    with _discover_store_lock:
        if _discover_sched_thread is not None and _discover_sched_thread.is_alive():
            return _discover_sched_thread
        _discover_sched_stop.clear()

        def _loop():
            while not _discover_sched_stop.wait(DISCOVER_SCHEDULER_TICK):
                try:
                    discover_run_due_refreshes(include_default=True)
                except Exception as e:
                    logging.warning("Discover daily worker error: %s", _sanitize_public_error(e))

        _discover_sched_thread = threading.Thread(target=_loop, name="reverb-discover-daily", daemon=True)
        _discover_sched_thread.start()
        return _discover_sched_thread


def stop_discover_background():
    _discover_sched_stop.set()


# ---------------------------------------------------------------------------
# IRC provider (persistent client: IRCHighway #ebooks, Undernet #bookz, custom)
# ---------------------------------------------------------------------------

IRC_SEARCH_TIMEOUT = 35.0
IRC_DCC_TIMEOUT = 120.0
_IRC_AUDIO_EXTS = {".m4b", ".mp3", ".m4a", ".ogg", ".opus", ".aac", ".flac", ".wav"}
_IRC_ARCHIVE_EXTS = {".zip", ".rar", ".7z", ".zab"}
_IRC_BOOK_EXTS = {".epub", ".pdf", ".mobi", ".azw3", ".azw", ".cbz", ".cbr", ".fb2", ".lit", ".rtf", ".djvu"} | _IRC_ARCHIVE_EXTS
_IRC_ARCHIVE_MIN_AUDIO_BYTES = 100 * 1024 * 1024  # 100 MB threshold for .zip/.rar/.7z audiobook archives
_IRC_IGNORE_EXTS = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".opf", ".nfo", ".sfv", ".par2", ".db", ".url", ".txt", ".htm", ".html"}


def _parse_size_bytes(size_str):
    """Parse IRC ::INFO:: sizes like '245.3MB', '1.2 GB', '736.12KB' into bytes (or 0)."""
    if not size_str:
        return 0
    m = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*(TB|GB|MB|KB|B)\b", size_str, re.I)
    if not m:
        return 0
    val = float(m.group(1))
    unit = m.group(2).upper()
    mult = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}.get(unit, 1)
    return int(val * mult)
_irc_cache = {}     # source_id -> record (in-process)
_irc_last_query = ""


class _IRCClient:
    """Persistent, thread-safe IRC client with background reader and DCC SEND support."""

    def __init__(self):
        self._conn_lock = threading.Lock()
        self._op_lock = threading.Lock()
        self._sock = None
        self._cfg_key = None
        self._nick = ""
        self._channel = ""
        self._connected = threading.Event()
        self._joined = threading.Event()
        self._online_nicks = set()
        self._dcc_queue = queue.Queue()
        self._dcc_accept_queue = queue.Queue()
        self._stop = False
        self._reader = None

    def _cfg_tuple(self, cfg):
        return (cfg["host"], int(cfg["port"]), bool(cfg["tls"]), cfg["channel"], cfg.get("nick", ""))

    def reset_if_changed(self, cfg):
        key = self._cfg_tuple(cfg)
        with self._conn_lock:
            if self._cfg_key and self._cfg_key != key:
                self._close_locked()

    def _close_locked(self):
        self._stop = True
        self._connected.clear()
        self._joined.clear()
        self._online_nicks.clear()
        s = self._sock
        self._sock = None
        self._cfg_key = None
        if s:
            try:
                s.sendall(b"QUIT :Reverb\r\n")
            except Exception:
                pass
            try:
                s.close()
            except Exception:
                pass

    def _send_raw(self, line):
        s = self._sock
        if not s:
            raise RuntimeError("IRC socket not connected")
        s.sendall((line + "\r\n").encode("utf-8", "replace"))

    def _reader_loop(self, sock, expected_chan):
        buf = b""
        while not self._stop and self._sock is sock:
            try:
                data = sock.recv(4096)
                if not data:
                    break
                buf += data
                while b"\r\n" in buf:
                    raw_line, buf = buf.split(b"\r\n", 1)
                    if not raw_line:
                        continue
                    line = raw_line.decode("utf-8", "replace")
                    self._handle_line(sock, line, expected_chan)
            except socket.timeout:
                continue
            except OSError:
                break
        with self._conn_lock:
            if self._sock is sock:
                self._connected.clear()
                self._joined.clear()
                self._sock = None

    def _handle_line(self, sock, line, expected_chan):
        if line.startswith("PING"):
            arg = line.split(" ", 1)[1] if " " in line else ""
            try:
                sock.sendall(("PONG " + arg + "\r\n").encode("utf-8", "replace"))
            except OSError:
                pass
            return
        if " 001 " in line:
            self._connected.set()
            return
        if " 433 " in line:
            # Nick already in use — pick a fresh random nick
            self._nick = "reverb" + uuid.uuid4().hex[:5]
            try:
                sock.sendall((f"NICK {self._nick}\r\n").encode())
            except OSError:
                pass
            return
        if " 353 " in line and " :" in line:
            # RPL_NAMREPLY: track online bots/users in channel
            names_part = line.split(" :", 1)[1]
            for raw_n in names_part.split():
                n = raw_n.lstrip("@+%~&")
                if n:
                    self._online_nicks.add(n.lower())
            return
        if " JOIN " in line:
            # Check if it's our own join or someone else joining
            prefix = line[1:].split("!", 1)[0] if line.startswith(":") else ""
            if prefix.lower() == self._nick.lower():
                self._joined.set()
            elif prefix:
                self._online_nicks.add(prefix.lower())
            return
        if " PART " in line or " QUIT " in line:
            prefix = line[1:].split("!", 1)[0] if line.startswith(":") else ""
            if prefix:
                self._online_nicks.discard(prefix.lower())
            return
        if "DCC SEND" in line:
            m = re.search(r'DCC SEND\s+(?:"([^"]+)"|(\S+))\s+(\d+)\s+(\d+)\s+(\d+)', line)
            if m:
                sender = line[1:].split("!", 1)[0] if line.startswith(":") else ""
                offer = {
                    "sender": sender,
                    "filename": m.group(1) or m.group(2),
                    "longip": int(m.group(3)),
                    "port": int(m.group(4)),
                    "size": int(m.group(5)),
                    "ts": time.monotonic(),
                }
                self._dcc_queue.put(offer)
            return
        if "DCC ACCEPT" in line:
            m = re.search(r'DCC ACCEPT\s+(?:"([^"]+)"|(\S+))\s+(\d+)\s+(\d+)', line)
            if m:
                sender = line[1:].split("!", 1)[0] if line.startswith(":") else ""
                self._dcc_accept_queue.put({
                    "sender": sender,
                    "filename": m.group(1) or m.group(2),
                    "port": int(m.group(3)),
                    "pos": int(m.group(4)),
                    "ts": time.monotonic(),
                })

    def ensure_connected(self, cfg):
        key = self._cfg_tuple(cfg)
        with self._conn_lock:
            if self._sock and self._cfg_key == key and self._connected.is_set() and self._joined.is_set():
                return
            self._close_locked()
            host, port, use_tls, channel, custom_nick = key
            raw = socket.create_connection((host, port), timeout=20)
            if use_tls:
                ctx = ssl.create_default_context()
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
                sock = ctx.wrap_socket(raw, server_hostname=host)
            else:
                sock = raw
            sock.settimeout(3.0)
            self._stop = False
            self._sock = sock
            self._cfg_key = key
            self._channel = channel
            self._nick = custom_nick or ("reverb" + uuid.uuid4().hex[:5])
            self._online_nicks.clear()
            self._reader = threading.Thread(target=self._reader_loop, args=(sock, channel), daemon=True)
            self._reader.start()
            self._send_raw(f"NICK {self._nick}")
            self._send_raw("USER reverb 0 * :Reverb")

        if not self._connected.wait(timeout=20):
            with self._conn_lock:
                self._close_locked()
            raise RuntimeError(f"IRC server {cfg['host']}:{cfg['port']} did not greet client")

        with self._conn_lock:
            if self._sock:
                self._send_raw(f"JOIN {cfg['channel']}")

        if not self._joined.wait(timeout=15):
            with self._conn_lock:
                self._close_locked()
            raise RuntimeError(f"Failed to join {cfg['channel']} on {cfg['host']}")

        # Brief settle so RPL_NAMREPLY populates online bot list
        time.sleep(1.0)

    def online_nicks(self):
        return set(self._online_nicks)

    def _drain_dcc_queue(self):
        while True:
            try:
                self._dcc_queue.get_nowait()
            except queue.Empty:
                break

    def _drain_dcc_accept_queue(self):
        while True:
            try:
                self._dcc_accept_queue.get_nowait()
            except queue.Empty:
                break

    def request_dcc_resume(self, sender, filename, port, pos, timeout=4.0):
        """Request CTCP DCC RESUME and wait briefly for a matching DCC ACCEPT."""
        if not sender or pos <= 0:
            return False
        fname_arg = f'"{filename}"' if any(ch.isspace() for ch in str(filename)) else str(filename)
        with self._op_lock:
            if not self._connected.is_set() or not self._sock:
                return False
            self._drain_dcc_accept_queue()
            try:
                self._send_raw(f"PRIVMSG {sender} :\x01DCC RESUME {fname_arg} {int(port)} {int(pos)}\x01")
            except Exception:
                return False
            deadline = time.monotonic() + float(timeout)
            while time.monotonic() < deadline:
                rem = max(0.1, deadline - time.monotonic())
                try:
                    acc = self._dcc_accept_queue.get(timeout=min(0.5, rem))
                except queue.Empty:
                    if not self._connected.is_set() or not self._sock:
                        return False
                    continue
                if acc.get("port") == int(port) and acc.get("pos") == int(pos):
                    if not acc.get("sender") or acc["sender"].lower() == sender.lower():
                        return True
            return False

    def request_dcc(self, cfg, message, timeout=IRC_SEARCH_TIMEOUT):
        """Send PRIVMSG to channel and wait for a DCC SEND offer."""
        with self._op_lock:
            self.ensure_connected(cfg)
            self._drain_dcc_queue()
            self._send_raw(f"PRIVMSG {cfg['channel']} :{message}")
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                rem = max(0.5, deadline - time.monotonic())
                try:
                    return self._dcc_queue.get(timeout=min(2.0, rem))
                except queue.Empty:
                    if not self._connected.is_set() or not self._sock:
                        raise RuntimeError("IRC connection dropped while waiting for DCC offer")
            raise RuntimeError(f"No DCC offer received on {cfg['host']} {cfg['channel']} within {int(timeout)}s")


_irc_client = _IRCClient()


def _dcc_download_bytes(offer, timeout=60):
    ip = ".".join(str((offer["longip"] >> (8 * i)) & 0xFF) for i in range(3, -1, -1))
    size = offer["size"]
    conn = socket.create_connection((ip, offer["port"]), timeout=timeout)
    conn.settimeout(30)
    try:
        chunks = []
        received = 0
        while received < size:
            chunk = conn.recv(min(65536, size - received))
            if not chunk:
                break
            chunks.append(chunk)
            received += len(chunk)
            try:
                conn.sendall((received & 0xFFFFFFFF).to_bytes(4, "big"))
            except OSError:
                pass
        data = b"".join(chunks)
    finally:
        conn.close()
    if len(data) < size:
        raise RuntimeError("Incomplete DCC transfer (%d/%d bytes)" % (len(data), size))
    return data


def _dcc_download_file(offer, dest_path, dl_id=None, label="Downloading", timeout=120, start_offset=0):
    dest_p = Path(dest_path)
    part_p = dest_p.with_name(dest_p.name + ".part")
    ip = ".".join(str((offer["longip"] >> (8 * i)) & 0xFF) for i in range(3, -1, -1))
    size = int(offer["size"] or 0)
    offset = int(start_offset or 0)
    if offset > 0 and (not part_p.exists() or part_p.stat().st_size != offset):
        offset = 0
    conn = socket.create_connection((ip, offer["port"]), timeout=timeout)
    conn.settimeout(60)
    def _close_dcc(c=conn):
        try:
            c.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            c.close()
        except OSError:
            pass
    _register_closer(_close_dcc)
    received = offset
    last_emit = 0.0
    mode = "ab" if offset > 0 else "wb"
    try:
        with open(part_p, mode) as f:
            while not size or received < size:
                _check_cancelled(dl_id)
                to_read = min(65536, size - received) if size else 65536
                try:
                    chunk = conn.recv(to_read)
                except OSError:
                    _check_cancelled(dl_id)
                    raise
                _check_cancelled(dl_id)
                if not chunk:
                    break
                f.write(chunk)
                received += len(chunk)
                try:
                    conn.sendall((received & 0xFFFFFFFF).to_bytes(4, "big"))
                except OSError:
                    pass
                now = time.monotonic()
                if dl_id and (now - last_emit >= 1.5):
                    last_emit = now
                    pct = min(100, int(received / size * 100)) if size else None
                    detail = f"{label} {pct}%" if pct is not None else f"{label} {received // (1024*1024)} MB"
                    update_download(dl_id, progress_pct=pct, detail=detail)
    finally:
        _unregister_closer(_close_dcc)
        conn.close()
    _check_cancelled(dl_id)
    if size and received < size:
        raise RuntimeError("Incomplete DCC transfer (%d/%d bytes)" % (received, size))
    os.replace(str(part_p), str(dest_p))
    return dest_p


def _split_author_title(name):
    """Best-effort split of a release filename (without extension) into (author, title)."""
    clean = re.sub(r"^[0-9a-f]{8,16}\s*\|\s*", "", name.strip(), flags=re.I)
    clean = re.sub(r"\s*\((?:retail|v\d+|unabridged|abridged|mp3|m4b|epub|pdf)\)\s*", " ", clean, flags=re.I)
    clean = re.sub(r"\s+", " ", clean).strip(" -_")
    if " - " in clean:
        left, right = clean.split(" - ", 1)
        return left.strip(), right.strip()
    m = re.match(r"^(.+?)\s+by\s+(.+)$", clean, re.I)
    if m:
        return m.group(2).strip(), m.group(1).strip()
    return "Unknown Author", clean or name


def _parse_irc_search_text(txt, online_nicks=None):
    """Parse IRC search-bot result text into normalized records.

    Supports both:
      1. Standard SearchBot / SearchOok lines: `!BotName <filename> ::INFO:: <size>`
      2. Undernet Oatmeal catalogue blocks: `<id> | <Author> - <Title> | <Source>` + `SOURCE: <url>`
    """
    online = online_nicks or set()
    results = []
    seen_triggers = set()

    # Pass 1: Standard !BotName triggers (IRCHighway #ebooks, Undernet #bookz bots)
    for raw in txt.splitlines():
        line = raw.strip()
        if not line.startswith("!") or len(line) < 6:
            continue
        if line.lower().startswith("!get ") or line.lower().startswith("!oatmeal "):
            continue
        size_info = ""
        trigger = line
        if "::INFO::" in line:
            trigger, size_info = line.split("::INFO::", 1)
            trigger = trigger.strip()
            size_info = size_info.strip()
        elif "::HASH::" in line:
            trigger = line.split("::HASH::", 1)[0].strip()
        parts = trigger.split(" ", 1)
        if len(parts) < 2:
            continue
        bot_nick = parts[0].lstrip("!")
        file_part = parts[1].strip()
        if not file_part:
            continue
        # Strip optional leading hash prefix like "9a826b49c68f | " for display
        display_name = re.sub(r"^[0-9a-f]{8,16}\s*\|\s*", "", file_part, flags=re.I).strip()
        ext = Path(display_name).suffix.lower()
        if ext in _IRC_IGNORE_EXTS:
            continue
        if ext and ext not in _IRC_AUDIO_EXTS and ext not in _IRC_BOOK_EXTS:
            continue
        if trigger in seen_triggers:
            continue
        seen_triggers.add(trigger)

        stem = Path(display_name).stem if ext else display_name
        author, title = _split_author_title(stem)
        size_bytes = _parse_size_bytes(size_info)
        has_audio_hint = bool(re.search(r"\b(audiobook|mp3|m4b|unabridged|abridged)\b", display_name, re.I))
        if ext in _IRC_AUDIO_EXTS:
            is_audio = True
        elif ext in _IRC_ARCHIVE_EXTS:
            # Archives (.zip/.rar/.7z) count as audiobooks only if >= 100 MB
            # (or >= 25 MB when explicitly tagged as an audiobook/mp3/m4b).
            is_audio = (size_bytes >= _IRC_ARCHIVE_MIN_AUDIO_BYTES) or (has_audio_hint and size_bytes >= 25 * 1024 * 1024)
        else:
            is_audio = False
        is_online = (bot_nick.lower() in online) if online else True
        rid = hashlib.sha1(trigger.encode("utf-8", "replace")).hexdigest()[:12]
        fmt_tag = ext.lstrip(".").upper() if ext else "FILE"
        desc_parts = [f"Bot: !{bot_nick}" + (" (online)" if is_online else " (offline?)"), fmt_tag]
        if size_info:
            desc_parts.append(size_info)
        desc_parts.append(display_name)
        est_dur = _estimate_irc_duration(size_bytes, display_name) if is_audio else None
        results.append({
            "source": "irc",
            "source_id": rid,
            "title": title or display_name,
            "author": author or "Unknown Author",
            "narrator": "",
            "duration_sec": est_dur,
            "duration_estimated": bool(est_dur),
            "cover_url": "",
            "audio_url": trigger,
            "chapter_urls": [],
            "language": "English",
            "category": f"{fmt_tag} · {size_info}" if size_info else fmt_tag,
            "description": " · ".join(desc_parts),
            "_is_audio": is_audio,
            "_is_online": is_online,
            "_ext": ext,
            "_size_bytes": size_bytes,
        })

    if results:
        return results

    # Pass 2: Fallback for Undernet Oatmeal catalogue blocks
    matches = []
    current = None
    for raw in txt.splitlines():
        line = raw.strip()
        if not line:
            continue
        m = re.match(r"^(\d{4,})\s*\|\s*(.+?)\s*\|\s*(.+?)\s*$", line)
        if m:
            if current:
                matches.append(current)
            bid, head, src = m.group(1), m.group(2).strip(), m.group(3).strip()
            parts = head.rsplit(" - ", 1)
            author, title = parts if len(parts) == 2 else ("", head)
            current = {
                "id": bid,
                "title": title.strip(),
                "author": author.strip(),
                "src_type": src,
                "source_url": "",
                "access": "",
            }
            continue
        if current is None:
            continue
        m = re.match(r"^(ACCESS|SOURCE):\s*(.+?)\s*$", line, re.I)
        if m:
            key = {"source": "source_url", "access": "access"}[m.group(1).lower()]
            current[key] = m.group(2).strip()
    if current:
        matches.append(current)

    for m in matches:
        url = m.get("source_url", "")
        if not url:
            continue
        ext = Path(urllib.parse.urlparse(url).path).suffix.lower()
        is_audio = ext in _IRC_AUDIO_EXTS
        results.append({
            "source": "irc",
            "source_id": m["id"],
            "title": m["title"] or m["id"],
            "author": m["author"] or "Unknown Author",
            "narrator": "",
            "duration_sec": None,
            "cover_url": "",
            "audio_url": url,
            "chapter_urls": [],
            "language": "English",
            "category": m.get("src_type", ""),
            "description": " ".join(x for x in [m.get("access"), m.get("src_type")] if x),
            "_is_audio": is_audio,
            "_is_online": True,
            "_ext": ext,
        })
    return results


def _irc_search_fetch(cfg, query):
    offer = _irc_client.request_dcc(cfg, f"@search {query}", timeout=IRC_SEARCH_TIMEOUT)
    data = _dcc_download_bytes(offer, timeout=60)
    try:
        z = zipfile.ZipFile(io.BytesIO(data))
        name = next((n for n in z.namelist() if n.lower().endswith(".txt")), None) or z.namelist()[0]
        txt = z.read(name).decode("utf-8", "replace")
    except Exception:
        txt = data.decode("utf-8", "replace")
    return _parse_irc_search_text(txt, online_nicks=_irc_client.online_nicks())


def search_irc(q, limit=25):
    global _irc_last_query
    _irc_last_query = q
    cfg = get_settings()["irc"]
    records = [r for r in _irc_search_fetch(cfg, q) if is_audiobook_candidate(r)]
    if cfg.get("audioOnly"):
        records = [r for r in records if r.get("_is_audio")]
        # Popular titles can hit SearchBot's 1,000-match cap with ebooks before any
        # audiobooks appear; fall back to an explicit audio query if needed.
        if not records and not re.search(r"\b(mp3|m4b|audiobook|m4a)\b", q, re.I):
            for suffix in ("mp3", "m4b"):
                try:
                    extra = [r for r in _irc_search_fetch(cfg, f"{q} {suffix}")
                             if r.get("_is_audio") and is_audiobook_candidate(r)]
                    if extra:
                        records = extra
                        break
                except Exception:
                    pass

    # Sort: online bots first, audiobooks first, preferred audio formats, then largest size first
    ext_rank = {".m4b": 0, ".m4a": 1, ".mp3": 2, ".zip": 3, ".rar": 4, ".7z": 5, ".epub": 6, ".pdf": 7, ".mobi": 8}
    records.sort(key=lambda r: (
        not r.get("_is_online", True),
        not r.get("_is_audio", False),
        ext_rank.get(r.get("_ext", ""), 9),
        -(r.get("_size_bytes") or 0),
        r["title"].lower(),
    ))

    out = []
    for r in records[:limit]:
        clean = {k: v for k, v in r.items() if not k.startswith("_")}
        clean["size_bytes"] = int(r.get("_size_bytes") or 0)
        clean["seeders"] = int(r.get("_seeders") or 0)
        clean["leechers"] = int(r.get("_leechers") or 0)
        _irc_cache[clean["source_id"]] = clean
        out.append(clean)
    return out


def get_irc_book(id):
    rid = str(id)
    rec = _irc_cache.get(rid)
    if rec:
        return rec
    if _irc_last_query:
        try:
            for rec in search_irc(_irc_last_query, 25):
                if rec["source_id"] == rid:
                    return rec
        except Exception:
            pass
    return {
        "source": "irc",
        "source_id": rid,
        "title": rid,
        "author": "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }


def _natural_sort_key(path):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", path.name)]


def _download_irc(d):
    trigger = (d.get("audio_url") or "").strip()
    if not trigger:
        rec = get_irc_book(d["source_id"])
        trigger = (rec.get("audio_url") or "").strip()
    if not trigger:
        raise RuntimeError("No IRC trigger or source URL for %s" % d["title"])

    tmp_dir = _dl_workspace(d["id"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    state = _load_dl_state(tmp_dir)
    trig_hash = _url_hash(trigger)

    dl_path = None
    if (
        state.get("transfer_complete")
        and state.get("trigger_hash") == trig_hash
        and state.get("dcc_file")
        and isinstance(state.get("dcc_size"), int)
    ):
        cand = tmp_dir / state["dcc_file"]
        if cand.exists() and cand.stat().st_size == state["dcc_size"]:
            dl_path = cand

    if dl_path is None:
        if trigger.startswith("!"):
            cfg = get_settings()["irc"]
            update_download(d["id"], detail="Requesting file from IRC bot…")
            offer = _irc_client.request_dcc(cfg, trigger, timeout=IRC_DCC_TIMEOUT)
            raw_name = sanitize_filename(Path(offer["filename"]).name or "download.bin")
            dl_path = tmp_dir / raw_name
            part_p = dl_path.with_name(dl_path.name + ".part")
            offer_size = int(offer.get("size") or 0)
            start_offset = 0
            label = "Downloading"
            if (
                offer_size > 0
                and part_p.exists()
                and state.get("trigger_hash") == trig_hash
                and state.get("dcc_file") == raw_name
                and state.get("dcc_size") == offer_size
            ):
                psize = part_p.stat().st_size
                if 0 < psize < offer_size:
                    update_download(d["id"], detail="Requesting DCC offset resume…")
                    if _irc_client.request_dcc_resume(offer.get("sender", ""), offer["filename"], offer["port"], psize):
                        start_offset = psize
                        label = "Resuming via DCC"
                        update_download(d["id"], detail="Resuming via DCC")
                    else:
                        label = "Downloading via DCC (offset resume unsupported; restarting)"
                        update_download(d["id"], detail=label)
            if start_offset == 0 and label == "Downloading":
                update_download(d["id"], detail="Downloading via DCC")
            _update_dl_state(
                tmp_dir,
                transfer_complete=False,
                trigger_hash=trig_hash,
                dcc_file=raw_name,
                dcc_size=offer_size,
            )
            _dcc_download_file(offer, dl_path, d["id"], label, start_offset=start_offset)
            _update_dl_state(
                tmp_dir,
                transfer_complete=True,
                trigger_hash=trig_hash,
                dcc_file=raw_name,
                dcc_size=dl_path.stat().st_size,
            )
        else:
            path_part = urllib.parse.urlparse(trigger).path
            ext_m = re.search(r"\.([a-z0-9]{2,5})$", path_part, re.I)
            ext = ext_m.group(1).lower() if ext_m else "html"
            dl_path = tmp_dir / f"source.{ext}"
            update_download(d["id"], detail="Downloading")
            _stream_to_file(trigger, dl_path, d["id"], "Downloading")
            _update_dl_state(
                tmp_dir,
                transfer_complete=True,
                trigger_hash=trig_hash,
                dcc_file=dl_path.name,
                dcc_size=dl_path.stat().st_size,
            )

    _check_cancelled(d["id"])
    ext = dl_path.suffix.lower()
    fmt = _dl_format(d)

    # Case 1: Archive (.zip / .rar / .7z) containing audio files (e.g. multi-part MP3 audiobook)
    if ext in _IRC_ARCHIVE_EXTS:
        extract_dir = _prepare_clean_dir(tmp_dir / "extracted")
        extracted_ok = False
        if ext == ".zip" and zipfile.is_zipfile(dl_path):
            with zipfile.ZipFile(dl_path) as zf:
                zf.extractall(extract_dir)
            extracted_ok = True
        elif shutil.which("unar"):
            r = subprocess.run(
                ["unar", "-q", "-o", str(extract_dir), str(dl_path)],
                capture_output=True, text=True, timeout=600,
            )
            extracted_ok = (r.returncode == 0)
        audio_files = sorted(
            [p for p in extract_dir.rglob("*") if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS],
            key=_natural_sort_key,
        ) if extracted_ok else []
        if audio_files:
            if len(audio_files) == 1 and audio_files[0].suffix.lower() in (".m4b", ".m4a"):
                _verify_audio(audio_files[0])
                out_path = book_output_path(d["author"], d["title"], "m4b")
                _place_file_atomic(audio_files[0], out_path)
                lib_size = Path(out_path).stat().st_size
                _complete_download(d["id"], path=str(out_path),
                                   size_bytes=lib_size, detail="Done", progress_pct=100, format="m4b")
                _cleanup_workspace(d["id"])
                return
            if len(audio_files) > 1:
                # Multi-file archive already has per-chapter audio files — place non-destructively into
                # <Author>/<Title>/ without re-encoding (Audiobookshelf reads them natively).
                book_dir = book_output_path(d["author"], d["title"], "mp3").parent
                placements = []
                used_names = set()
                first_out = None
                for idx, af in enumerate(audio_files, 1):
                    dest_name = sanitize_filename(af.name)
                    if dest_name.lower() in used_names:
                        dest_name = f"{idx:03d} - {dest_name}"
                    used_names.add(dest_name.lower())
                    dest = book_dir / dest_name
                    placements.append((af, dest))
                    if first_out is None:
                        first_out = dest
                total_bytes = 0
                for src_p, dest in placements:
                    _check_cancelled(d["id"])
                    _place_file_atomic(src_p, dest)
                    total_bytes += Path(dest).stat().st_size
                first_fmt = first_out.suffix.lstrip(".").lower() if first_out else "mp3"
                _complete_download(d["id"], path=str(first_out),
                                   size_bytes=total_bytes, detail=f"Done ({len(audio_files)} files)",
                                   progress_pct=100, format=first_fmt)
                _cleanup_workspace(d["id"])
                return
            # Single audio file extracted from archive — handle via single-file path below
            dl_path = audio_files[0]
            ext = dl_path.suffix.lower()

    # Case 2: Direct M4B / M4A audiobook
    if ext in (".m4b", ".m4a"):
        _verify_audio(dl_path)
        out_path = book_output_path(d["author"], d["title"], "m4b")
        _place_file_atomic(dl_path, out_path)
        lib_size = Path(out_path).stat().st_size
        _complete_download(d["id"], path=str(out_path),
                           size_bytes=lib_size, detail="Done", progress_pct=100, format="m4b")
        _cleanup_workspace(d["id"])
        return

    # Case 3: Direct MP3 audiobook — only chapter & convert to M4B if it has no embedded chapters
    if ext == ".mp3":
        _verify_audio(dl_path)
        total = _probe_duration(dl_path)
        embedded = _embedded_chapter_boundaries(dl_path)
        has_chapters = bool(embedded and (not total or embedded[-1] <= total * 1.15))
        if fmt == "m4b" and not has_chapters:
            conv_dir = _prepare_clean_dir(tmp_dir / "conv")
            tmp_m4b = conv_dir / "out.m4b"
            update_download(d["id"], status="converting", detail="Detecting chapters", progress_pct=0)
            chapters = _detect_chapters(dl_path, total_sec=total)
            base_label = f"Converting to M4B ({len(chapters) + 1} chapters)" if chapters else "Converting to M4B"
            def _on_mp3_prog(pct, cur_sec, speed_str, eta):
                parts = [base_label]
                if pct is not None: parts.append(f"{pct}%")
                if speed_str: parts.append(speed_str)
                if eta is not None: parts.append(_fmt_eta(eta))
                update_download(d["id"], status="converting", detail=" · ".join(parts), progress_pct=pct)
            _convert_to_m4b(dl_path, d["title"], d["author"], d.get("narrator", ""),
                            d.get("cover_url", ""), tmp_m4b, chapters=chapters, on_progress=_on_mp3_prog, work_dir=conv_dir)
            _verify_audio(tmp_m4b)
            out_path = book_output_path(d["author"], d["title"], "m4b")
            _place_file_atomic(tmp_m4b, out_path)
            lib_size = Path(out_path).stat().st_size
            done_detail = f"Done ({len(chapters) + 1} chapters)" if chapters else "Done"
            _complete_download(d["id"], path=str(out_path),
                               size_bytes=lib_size, detail=done_detail, progress_pct=100, format="m4b")
            _cleanup_workspace(d["id"])
            return
        out_path = book_output_path(d["author"], d["title"], "mp3")
        _place_file_atomic(dl_path, out_path)
        lib_size = Path(out_path).stat().st_size
        done_detail = f"Done ({len(embedded) + 1} chapters)" if has_chapters else "Done"
        _complete_download(d["id"], path=str(out_path),
                           size_bytes=lib_size, detail=done_detail, progress_pct=100, format="mp3")
        _cleanup_workspace(d["id"])
        return

    # Case 4: Ebook or other file (.epub, .pdf, .mobi, .zip, etc.)
    out_ext = ext.lstrip(".") or "bin"
    if out_ext in ("html", "txt") and dl_path.stat().st_size < 100:
        raise RuntimeError("Source returned too little data (%d bytes)" % dl_path.stat().st_size)
    out_path = book_output_path(d["author"], d["title"], out_ext)
    _place_file_atomic(dl_path, out_path)
    lib_size = Path(out_path).stat().st_size
    _complete_download(d["id"], path=str(out_path),
                       size_bytes=lib_size, detail="Done", progress_pct=100, format=out_ext)
    _cleanup_workspace(d["id"])


# ---------------------------------------------------------------------------
# Native torrent indexers (Reverb search + built-in aria2c client, zero seeding)
# ---------------------------------------------------------------------------



def _fmt_size_short(size_bytes):
    if not size_bytes or size_bytes <= 0:
        return ""
    val = float(size_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024 or unit == "TB":
            return f"{val:.1f} {unit}" if val < 100 else f"{val:.0f} {unit}"
        val /= 1024.0
    return ""


def _resolve_torrent_magnet_or_file(target, tmp_dir):
    """Return either a magnet:? URI or local .torrent file path ready for aria2c.

    Reuses a previously downloaded job.torrent in tmp_dir when the target URL matches.
    """
    if target.startswith("magnet:"):
        return target

    tpath = Path(tmp_dir) / "job.torrent"
    state = _load_dl_state(tmp_dir)
    thash = _url_hash(target)
    if tpath.exists() and tpath.stat().st_size > 0 and state.get("torrent_file_url_hash") == thash:
        return str(tpath)

    class _NoMagnetRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            if newurl and newurl.startswith("magnet:"):
                raise urllib.error.HTTPError(newurl, code, "MAGNET_REDIRECT", headers, fp)
            return super().redirect_request(req, fp, code, msg, headers, newurl)

    headers = dict(HTTP_HEADERS)
    opener = urllib.request.build_opener(_NoMagnetRedirect())
    req = urllib.request.Request(target, headers=headers)
    try:
        with opener.open(req, timeout=30) as r:
            data = r.read()
        tmp_t = tpath.with_name(f".job.{uuid.uuid4().hex[:8]}.torrent.tmp")
        tmp_t.write_bytes(data)
        os.replace(str(tmp_t), str(tpath))
        _update_dl_state(tmp_dir, torrent_file_url_hash=thash)
        return str(tpath)
    except urllib.error.HTTPError as e:
        loc = e.headers.get("Location", "") if e.headers else ""
        if loc.startswith("magnet:"):
            return loc
        if str(e.url).startswith("magnet:"):
            return str(e.url)
        raise


def search_magnet(q, limit=1):
    """Return a single record for a direct magnet:? link pasted in Search."""
    q_strip = (q or "").strip()
    if not q_strip.startswith("magnet:?"):
        return []
    dn = (urllib.parse.parse_qs(urllib.parse.urlparse(q_strip).query).get("dn") or ["Magnet Audiobook"])[0]
    author, title = _split_author_title(dn)
    rid = hashlib.sha1(q_strip.encode("utf-8", "replace")).hexdigest()[:12]
    rec = {
        "source": "magnet",
        "source_id": rid,
        "title": title or dn,
        "author": author or "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "duration_estimated": False,
        "cover_url": "",
        "audio_url": q_strip,
        "chapter_urls": [],
        "language": "English",
        "category": "Magnet link",
        "description": dn,
    }
    _magnet_cache[rid] = rec
    return [rec]


# ---------------------------------------------------------------------------
# Native torrent indexers: Knaben, LimeTorrents
# (self-contained; no external proxy required)
# ---------------------------------------------------------------------------
_INDEXER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
_INDEXER_DISPLAY = {"knaben": "Knaben", "limetorrents": "LimeTorrents"}
_INDEXER_DETAIL_SOURCES = ("limetorrents",)
_INDEXER_DETAIL_RESOLVE_CACHE = {}
_native_cache = {}
_magnet_cache = {}


def _indexer_display_name(source):
    return _INDEXER_DISPLAY.get(source) or source


def _indexer_native_record(source, source_id, raw_title, magnet, size_bytes=0, seeders=0, leechers=0, duration_sec=None):
    author, title = _split_author_title(raw_title)
    size_str = _fmt_size_short(size_bytes or 0)
    display = _INDEXER_DISPLAY.get(source) or source
    cat_parts = []
    if size_str:
        cat_parts.append(size_str)
    cat_parts.append(display)
    stat_parts = []
    if seeders:
        stat_parts.append(f"{seeders} seeders")
    if leechers:
        stat_parts.append(f"{leechers} leechers")
    return {
        "source": source,
        "source_id": source_id,
        "title": title or raw_title,
        "raw_title": raw_title,
        "author": author or "Unknown Author",
        "narrator": "",
        "duration_sec": duration_sec,
        "duration_estimated": bool(duration_sec),
        "cover_url": "",
        "audio_url": magnet or "",
        "chapter_urls": [],
        "language": "English",
        "category": " · ".join(cat_parts),
        "description": f"{display} · {seeders} seeders" + (f" · {leechers} leechers" if leechers else "") + (f" · {size_str}" if size_str else "") + f" · {raw_title}",
        "stat": " · ".join(stat_parts),
        "_size_bytes": int(size_bytes or 0),
        "_seeders": int(seeders or 0),
        "_leechers": int(leechers or 0),
    }


_DOH_CACHE = {}


def _doh_resolve(host):
    """Resolve a hostname over DNS-over-HTTPS (bypasses a filtering LAN resolver)."""
    hit = _DOH_CACHE.get(host)
    if hit and hit[1] > time.time():
        return hit[0]
    last_err = None
    for doh in ("https://1.1.1.1/dns-query", "https://8.8.8.8/resolve"):
        try:
            req = urllib.request.Request(
                doh + "?name=%s&type=A" % urllib.parse.quote(host),
                headers={"Accept": "application/dns-json", "User-Agent": _INDEXER_UA},
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                ans = json.loads(r.read().decode("utf-8", "replace")).get("Answer") or []
            ips = [a["data"] for a in ans if a.get("type") == 1 and a.get("data") not in ("0.0.0.0", "")]
            if ips:
                _DOH_CACHE[host] = (ips[0], time.time() + 600)
                return ips[0]
        except Exception as e:
            last_err = e
    raise last_err or RuntimeError("DoH lookup returned no address for %s" % host)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS to a fixed IP while keeping the real hostname for SNI/cert checks."""

    def __init__(self, host, ip, timeout=30):
        self._pin_ctx = ssl.create_default_context()
        super().__init__(host, timeout=timeout, context=self._pin_ctx)
        self._pin_ip = ip

    def connect(self):
        sock = socket.create_connection((self._pin_ip, self.port), self.timeout)
        self.sock = self._pin_ctx.wrap_socket(sock, server_hostname=self.host)


def _pinned_https_fetch(url, timeout=30, method="GET", body=None, headers=None):
    for _ in range(4):
        u = urllib.parse.urlsplit(url)
        if u.scheme != "https" or not u.hostname:
            raise RuntimeError("Pinned fetch needs an https URL")
        conn = _PinnedHTTPSConnection(u.hostname, _doh_resolve(u.hostname), timeout=timeout)
        try:
            path = (u.path or "/") + ("?" + u.query if u.query else "")
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            if r.status in (301, 302, 303, 307, 308) and r.getheader("Location"):
                url = urllib.parse.urljoin(url, r.getheader("Location"))
                continue
            if r.status >= 400:
                raise urllib.error.HTTPError(url, r.status, r.reason, r.headers, None)
            data = r.read(4_000_001)
        finally:
            conn.close()
        if len(data) > 4_000_000:
            raise RuntimeError("Response too large")
        return data
    raise RuntimeError("Too many redirects")


def _native_http_fetch(url, timeout=30, retries=2, method="GET", body=None, headers=None):
    hdrs = {**HTTP_HEADERS, "User-Agent": _INDEXER_UA, **(headers or {})}
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
            if len(data) > 4_000_000:
                raise RuntimeError("Response too large")
            return data
        except urllib.error.HTTPError as e:
            last_err = e
        except (urllib.error.URLError, OSError) as e:
            # Connection-level failure (e.g. a LAN DNS filter answering 0.0.0.0):
            # retry once against the address from DNS-over-HTTPS.
            last_err = e
            if url.startswith("https://"):
                try:
                    return _pinned_https_fetch(url, timeout=timeout, method=method, body=body, headers=hdrs)
                except Exception as e2:
                    last_err = e2
        except Exception as e:
            last_err = e
        if attempt < retries - 1:
            time.sleep(2)
    raise last_err or RuntimeError("Fetch failed")


def _native_http_get_json(url, timeout=30, retries=2):
    last_err = None
    for attempt in range(retries):
        try:
            data = _native_http_fetch(url, timeout=timeout, retries=1)
            return json.loads(data.decode("utf-8", "replace"))
        except Exception as e:
            last_err = e
            if attempt < retries - 1:
                time.sleep(2)
    raise last_err or RuntimeError("JSON fetch failed")


def _indexer_finalize(items, limit, source, cache):
    min_seeds = int((get_settings().get("indexers") or {}).get("minSeeders", 0) or 0)
    if min_seeds > 0:
        items = [it for it in items if it["_seeders"] >= min_seeds]
    items = [it for it in items if is_audiobook_candidate(it)]
    items.sort(key=lambda x: (-x["_seeders"], x["title"].lower()))
    out = []
    for it in items[:limit]:
        clean = {k: v for k, v in it.items() if not k.startswith("_")}
        clean["size_bytes"] = int(it.get("_size_bytes") or 0)
        clean["seeders"] = int(it.get("_seeders") or 0)
        clean["leechers"] = int(it.get("_leechers") or 0)
        cache[f"{source}:{clean['source_id']}"] = clean
        out.append(clean)
    return out


def search_knaben(q, limit=20):
    """Search Knaben (https://api.knaben.org) directly, filtered to audiobooks."""
    q_strip = (q or "").strip()
    if not q_strip:
        return []
    body = {
        "search_field": "title",
        "query": q_strip,
        "order_by": "seeders",
        "order_direction": "desc",
        "size": 25,
        "hide_unsafe": True,
        "categories": [1000000],
    }
    last_err = None
    data = None
    for attempt in range(2):
        try:
            data = json.loads(_native_http_fetch(
                "https://api.knaben.org/v1", timeout=30, retries=1,
                method="POST",
                body=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json", "Accept": "application/json"},
            ).decode("utf-8", "replace"))
            break
        except Exception as e:
            last_err = e
            if attempt == 0:
                time.sleep(2)
    if data is None:
        raise last_err or RuntimeError("Knaben search failed")
    items = []
    seen = set()
    for hit in (data.get("hits") or []):
        if not isinstance(hit, dict):
            continue
        raw_title = str(hit.get("title") or "").strip()
        if not raw_title:
            continue
        h = str(hit.get("hash") or "").strip()
        magnet = str(hit.get("magnetUrl") or "").strip()
        if not magnet:
            if not h:
                continue
            magnet = "magnet:?xt=urn:btih:%s&dn=%s" % (h, urllib.parse.quote(raw_title))
        rid = "knaben-%s" % str(hit.get("id") or h)
        if rid in seen:
            continue
        seen.add(rid)
        seeders = int(hit.get("liveSeeders") or hit.get("seeders") or 0)
        leechers = int(hit.get("livePeers") or hit.get("peers") or 0)
        size_bytes = int(hit.get("bytes") or 0)
        items.append(_indexer_native_record("knaben", rid, raw_title, magnet, size_bytes, seeders, leechers))
    return _indexer_finalize(items, limit, "knaben", _native_cache)


_LIME_BASE = "https://www.limetorrents.fun"
_LIME_TRACKERS = (
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
)


def search_limetorrents(q, limit=20):
    """Search LimeTorrents (HTML). Magnets are built from the info-hash in each
    row, so no details-page fetch is needed."""
    q_strip = (q or "").strip()
    if not q_strip:
        return []
    url = "%s/search/all/%s/seeds/1/" % (_LIME_BASE, urllib.parse.quote(q_strip))
    body = _native_http_fetch(url, timeout=30).decode("utf-8", "replace")
    items = []
    seen = set()
    for row_html in re.findall(r"<tr[^>]*>(.*?)</tr>", body, re.S | re.I):
        if "tt-name" not in row_html:
            continue
        # Real results link to /<slug>-torrent-<id>.html; sponsored rows do not.
        m_link = re.search(r'<a href="(/[^"]+-torrent-\d+\.html)"[^>]*>(.*?)</a>', row_html, re.S | re.I)
        if not m_link:
            continue
        href = html_unescape(m_link.group(1))
        raw_title = re.sub(r"<[^>]+>", "", m_link.group(2))
        raw_title = html_unescape(re.sub(r"\s+", " ", raw_title).strip())
        if not raw_title or raw_title.endswith(".."):
            # Listing truncates long names; recover the full one from the slug.
            slug = re.sub(r"-torrent-\d+\.html$", "", href.lstrip("/"))
            raw_title = re.sub(r"\s+", " ", slug.replace("-", " ")).strip() or raw_title
        if not raw_title or href in seen:
            continue
        seen.add(href)

        def _cell(cls):
            m = re.search(r'<td class="%s">(.*?)</td>' % cls, row_html, re.S | re.I)
            return re.sub(r"<[^>]+>", "", m.group(1)).replace(",", "").strip() if m else ""

        m_size = re.search(r'<td class="tdnormal">\s*([\d.,]+\s*[KMGT]i?B)\s*</td>', row_html, re.I)
        size_bytes = _abb_parse_size_bytes(m_size.group(1).replace(",", "") if m_size else "")
        seeders = _int_or_zero(_cell("tdseed"))
        leechers = _int_or_zero(_cell("tdleech"))
        details_url = _LIME_BASE + href
        m_hash = re.search(r"/torrent/([0-9A-Fa-f]{40})\.torrent", row_html)
        if m_hash:
            target = "magnet:?xt=urn:btih:%s&dn=%s%s" % (
                m_hash.group(1).lower(), urllib.parse.quote(raw_title),
                "".join("&tr=" + urllib.parse.quote(t, safe="") for t in _LIME_TRACKERS))
        else:
            target = details_url
        rid = "limetorrents-%s" % hashlib.sha1(details_url.encode("utf-8", "replace")).hexdigest()[:12]
        items.append(_indexer_native_record("limetorrents", rid, raw_title, target, size_bytes, seeders, leechers))
    return _indexer_finalize(items, limit, "limetorrents", _native_cache)


def _int_or_zero(text):
    m = re.search(r"(\d+)", re.sub(r"<[^>]+>", "", str(text or "")))
    return int(m.group(1)) if m else 0


def _get_native_book(source, id):
    rid = str(id)
    rec = _native_cache.get(f"{source}:{rid}")
    if rec:
        return rec
    return {
        "source": source,
        "source_id": rid,
        "title": rid,
        "author": "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }


def get_knaben_book(id):
    return _get_native_book("knaben", id)


def get_limetorrents_book(id):
    return _get_native_book("limetorrents", id)


def get_magnet_book(id):
    rid = str(id)
    rec = _magnet_cache.get(rid)
    if rec:
        return rec
    return {
        "source": "magnet",
        "source_id": rid,
        "title": rid,
        "author": "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }


def _indexer_details_magnet(details_url):
    """Resolve an indexer details page to a magnet:? URI (or the raw .torrent
    URL when the page exposes none). Cached per URL."""
    key = str(details_url or "").strip()
    if not key:
        return ""
    cached = _INDEXER_DETAIL_RESOLVE_CACHE.get(key)
    if cached:
        return cached
    url = key
    try:
        body = _native_http_fetch(key, timeout=30).decode("utf-8", "replace")
        m = re.search(r'href="(magnet:[^"]+)"', body)
        if m:
            url = html_unescape(m.group(1))
        else:
            m = re.search(r'href="([^"]+\.torrent(?:\?[^"]*)?)"', body, re.I)
            if m:
                url = html_unescape(m.group(1))
    except Exception:
        url = key
    _INDEXER_DETAIL_RESOLVE_CACHE[key] = url
    return url


def _download_indexer(d):
    """Download a native indexer entry via aria2c."""
    _download_torrent(d)



# ---------------------------------------------------------------------------
# Native torrent providers: AudioBook Bay + The Pirate Bay
# (self-contained; no external proxy required)
# ---------------------------------------------------------------------------
# AudioBook Bay moves domains (audiobookbay.lu went NXDOMAIN late 2026). Mirrors
# are tried in order; the first one that answers with a real ABB page becomes
# _ABB_SITE for later requests. .is/.fi serve plain HTTP (their HTTPS cert is
# broken and redirects to http anyway).
_ABB_MIRRORS = ("http://audiobookbay.is", "http://audiobookbay.fi", "https://audiobookbay.lu")
_ABB_SITE = _ABB_MIRRORS[0]
_ABB_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
           "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_abb_cache = {}           # slug -> record
_abb_detail_cache = {}    # slug -> info_hash (or "")
_piratebay_cache = {}     # torrent id -> record

_ABB_RE_BLOCK = re.compile(
    r"(?is)(<(?P<tag>[a-zA-Z][\w:-]*)\b[^>]*?\bclass\s*=\s*(?P<q>[\"'])[^\"']*\bre-ab\b[^\"']*(?P=q)[^>]*>)"
    r"(?P<body>[^<]*)"
    r"</(?P=tag)\s*>"
)
_ABB_RE_HIDDEN_STYLE = re.compile(r"""\sstyle\s*=\s*(["'])display\s*:\s*none\s*;?\1""", re.I)


def _abb_try_decode(body):
    raw = re.sub(r"[^A-Za-z0-9+/=]", "", body)
    if len(raw) < 32:
        return None
    raw += "=" * (-len(raw) % 4)
    try:
        decoded = base64.b64decode(raw, validate=True).decode("utf-8", "replace")
    except (binascii.Error, ValueError):
        return None
    if "<" not in decoded:
        return None
    return decoded


def _abb_reveal_html(content):
    """Decode text-only .re-ab base64 blocks in place (the work done for the
    abb-reveal proxy, now contained in Reverb)."""
    for _ in range(3):
        matches = [m for m in _ABB_RE_BLOCK.finditer(content) if _abb_try_decode(m.group("body"))]
        if not matches:
            break
        for match in reversed(matches):
            decoded = _abb_try_decode(match.group("body"))
            if decoded is None:
                continue
            opening = _ABB_RE_HIDDEN_STYLE.sub("", match.group(1), count=1)
            content = content[:match.start()] + opening + decoded + content[match.end("body"):]
    return content


def _abb_fetch_html(url, timeout=30):
    """Fetch an ABB page, failing over across _ABB_MIRRORS. `url` may be a
    path or a full URL on any (old or current) ABB host."""
    global _ABB_SITE
    u = urllib.parse.urlsplit(url)
    path = (u.path or "/") + ("?" + u.query if u.query else "")
    if u.hostname and "audiobookbay" not in u.hostname:
        sites = [""]  # not an ABB host: fetch as-is
        path = url
    else:
        sites = [_ABB_SITE] + [s for s in _ABB_MIRRORS if s != _ABB_SITE]
    last_err = None
    for site in sites:
        for attempt in range(2):
            try:
                req = urllib.request.Request(site + path, headers={**HTTP_HEADERS, "User-Agent": _ABB_UA})
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    data = r.read()
                if len(data) > 3_500_000:
                    raise RuntimeError("AudioBook Bay page too large")
                text = data.decode("utf-8", "replace")
                if site and "audiobookbay" not in text.lower():
                    raise RuntimeError("%s did not return an AudioBook Bay page" % site)
                if site:
                    _ABB_SITE = site
                return text
            except urllib.error.HTTPError as e:
                last_err = e
                break  # server answered; try the next mirror
            except Exception as e:
                last_err = e
                if attempt == 0 and not isinstance(e, RuntimeError):
                    time.sleep(2)
                    continue
                break
    raise last_err or RuntimeError("AudioBook Bay unreachable")


def _abb_split_title_author(name):
    """Split an AudioBook Bay post title ('Title - Author' or 'Author - Title').
    Only splits when the last segment looks like a person/people; otherwise
    keeps the full raw title and no author. Returns (author, title)."""
    parts = name.rsplit(" - ", 1)
    if len(parts) == 2:
        first, last = parts[0].strip(), parts[1].strip()
        if last and ":" not in last and len(last.split()) <= 8:
            return last, first
    return "", name


def _abb_parse_size_bytes(text):
    m = re.search(r"([0-9.]+)\s*(TB|GB|MB|KB)s?\b", text or "", re.I)
    if not m:
        return 0
    val = float(m.group(1))
    mult = {"TB": 1024**4, "GB": 1024**3, "MB": 1024**2, "KB": 1024}[m.group(2).upper()]
    return int(val * mult)


def _abb_parse_posts(html):
    posts = []
    for chunk in html.split('<div class="post">'):
        if "postTitle" not in chunk:
            continue
        post = {}
        m = re.search(r'<h2><a href="([^"]+)"[^>]*>(.*?)</a></h2>', chunk, re.S)
        if not m:
            continue
        href = m.group(1).strip()
        raw_title = re.sub(r"<[^>]+>", "", m.group(2))
        raw_title = html_unescape(re.sub(r"\s+", " ", raw_title).strip())
        if not raw_title:
            continue
        slug = href.strip("/").split("/")[-1]
        if not slug:
            continue
        post["slug"] = slug
        author, title = _abb_split_title_author(raw_title)
        post["title"] = title or raw_title
        post["author"] = author
        post["href"] = href
        m_img = re.search(r'<img\s+[^>]*src="([^"]+)"', chunk)
        if m_img:
            src = html_unescape(m_img.group(1).strip())
            if src.startswith("//"):
                src = "https:" + src
            elif src.startswith("/"):
                src = _ABB_SITE + src
            if src.startswith("http"):
                post["cover"] = src
        m_lang = re.search(r"Language:\s*([^<]+)", chunk, re.I)
        if m_lang:
            post["language"] = html_unescape(m_lang.group(1)).split("<")[0].strip() or "English"
        m_fmt = re.search(r"Format:\s*(?:<span[^>]*>)?([A-Za-z0-9]+)", chunk, re.I)
        if m_fmt:
            post["format"] = m_fmt.group(1).upper()
        m_size = re.search(r"File Size:(.*?)</p>", chunk, re.S)
        if m_size:
            size_text = re.sub(r"<[^>]+>", " ", m_size.group(1))
            post["size_bytes"] = _abb_parse_size_bytes(size_text)
        posts.append(post)
    return posts


def search_audiobookbay(q, limit=20):
    """Search AudioBook Bay (see _ABB_MIRRORS) directly, decoding any base64
    display-hidden rows in-app (the reveal work, contained)."""
    q_strip = (q or "").strip()
    if not q_strip:
        return []
    html = _abb_fetch_html("/?s=%s" % urllib.parse.quote(q_strip))
    html = _abb_reveal_html(html)
    posts = _abb_parse_posts(html)
    items = []
    seen = set()
    for post in posts:
        slug = post["slug"]
        if slug in seen:
            continue
        seen.add(slug)
        author, title = post["author"], post["title"]
        if not title:
            continue
        size_bytes = post.get("size_bytes") or 0
        size_str = _fmt_size_short(size_bytes)
        fmt = post.get("format") or ""
        cat_parts = []
        if fmt:
            cat_parts.append(fmt)
        if size_str:
            cat_parts.append(size_str)
        cat_parts.append("AudioBook Bay")
        rec = {
            "source": "audiobookbay",
            "source_id": slug,
            "title": title,
            "author": author or "Unknown Author",
            "narrator": "",
            "duration_sec": None,
            "duration_estimated": False,
            "cover_url": post.get("cover") or "",
            "audio_url": "%s%s" % (_ABB_SITE, post["href"]),
            "chapter_urls": [],
            "language": post.get("language") or "English",
            "category": " · ".join(cat_parts),
            "description": " · ".join(cat_parts) + " · " + post["href"],
            "stat": "",
            "_size_bytes": size_bytes,
        }
        items.append(rec)

    items.sort(key=lambda x: x["title"].lower())
    out = []
    for it in items[:limit]:
        clean = {k: v for k, v in it.items() if not k.startswith("_")}
        clean["size_bytes"] = int(it.get("_size_bytes") or 0)
        clean["seeders"] = int(it.get("_seeders") or 0)
        clean["leechers"] = int(it.get("_leechers") or 0)
        _abb_cache[clean["source_id"]] = clean
        out.append(clean)
    return out


def get_audiobookbay_book(id):
    rid = str(id)
    rec = _abb_cache.get(rid)
    if rec:
        return rec
    return {
        "source": "audiobookbay",
        "source_id": rid,
        "title": rid,
        "author": "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }


def _abb_detail_info(slug, url):
    """Fetch the ABB detail page and extract the torrent info hash (or '')."""
    if slug in _abb_detail_cache:
        return _abb_detail_cache[slug]
    info = ""
    try:
        page = _abb_fetch_html(url)
        idx = page.lower().find("info hash")
        if idx >= 0:
            m = re.search(r"[a-f0-9]{40}", page[idx:], re.I)
            if m:
                info = m.group(0).lower()
    except Exception:
        info = ""
    _abb_detail_cache[slug] = info
    return info


def _download_audiobookbay(d):
    """Download an AudioBook Bay entry via aria2c/TorBox from its torrent info hash."""
    tmp_dir = _dl_workspace(d["id"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    state = _load_dl_state(tmp_dir)
    saved_target = (state.get("resolved_target") or "").strip()
    if saved_target.startswith("magnet:"):
        _download_torrent({**d, "audio_url": saved_target})
        return
    rid = d["source_id"]
    url = (d.get("audio_url") or "").strip()
    if url.startswith("magnet:"):
        _update_dl_state(tmp_dir, resolved_target=url)
        _download_torrent({**d, "audio_url": url})
        return
    if not url:
        rec = _abb_cache.get(rid) or {}
        url = (rec.get("audio_url") or "").strip()
    if not url:
        raise RuntimeError("No AudioBook Bay URL for %s" % d["title"])
    info = _abb_detail_info(rid, url)
    if not info:
        raise RuntimeError("Could not resolve torrent info hash for %s" % d["title"])
    magnet = "magnet:?xt=urn:btih:%s&dn=%s" % (info, urllib.parse.quote(d["title"]))
    _update_dl_state(tmp_dir, resolved_target=magnet)
    _download_torrent({**d, "audio_url": magnet})


# --- The Pirate Bay (apibay.org) ---
_PIRATEBAY_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"


def _piratebay_search_json(q, timeout=30, retries=2):
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                "https://apibay.org/q.php?q=%s" % urllib.parse.quote(q),
                headers={**HTTP_HEADERS, "User-Agent": _PIRATEBAY_UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = json.loads(r.read().decode("utf-8", "replace"))
            if isinstance(data, list):
                return data
        except Exception as e:
            last_err = e
        if attempt < retries - 1:
            time.sleep(3)
    raise last_err or RuntimeError("The Pirate Bay search failed")


def search_piratebay(q, limit=20):
    """Search The Pirate Bay (Audiobooks category) via the apibay.org JSON API."""
    q_strip = (q or "").strip()
    if not q_strip:
        return []
    rows = _piratebay_search_json(q_strip)
    items = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        cat = str(row.get("category") or "").strip()
        if cat != "102":  # Audio books
            continue
        info_hash = str(row.get("info_hash") or "").strip().upper()
        if not info_hash or info_hash == "0000000000000000000000000000000000000000":
            continue
        rid = "tpb-%s" % str(row.get("id") or info_hash)
        if rid in seen:
            continue
        seen.add(rid)
        seeders = int(row.get("seeders") or 0)
        leechers = int(row.get("leechers") or 0)
        raw_title = str(row.get("name") or "").strip()
        if not raw_title:
            continue
        size_bytes = int(row.get("size") or 0)
        author, title = _split_author_title(raw_title)
        size_str = _fmt_size_short(size_bytes)
        magnet = "magnet:?xt=urn:btih:%s&dn=%s" % (info_hash, urllib.parse.quote(raw_title))
        cat_parts = []
        if size_str:
            cat_parts.append(size_str)
        cat_parts.append("The Pirate Bay")
        items.append({
            "source": "piratebay",
            "source_id": rid,
            "title": title or raw_title,
            "raw_title": raw_title,
            "author": author or "Unknown Author",
            "narrator": "",
            "duration_sec": None,
            "duration_estimated": False,
            "cover_url": "",
            "audio_url": magnet,
            "chapter_urls": [],
            "language": "English",
            "category": " · ".join(cat_parts),
            "description": f"The Pirate Bay · {seeders} seeders · {leechers} leechers" + (f" · {size_str}" if size_str else "") + f" · {raw_title}",
            "stat": f"{seeders} seeders · {leechers} leechers",
            "_seeders": seeders,
            "_leechers": leechers,
        })

    items = [it for it in items if is_audiobook_candidate(it)]
    items.sort(key=lambda x: (-x["_seeders"], x["title"].lower()))
    out = []
    for it in items[:limit]:
        clean = {k: v for k, v in it.items() if not k.startswith("_")}
        clean["size_bytes"] = int(it.get("_size_bytes") or 0)
        clean["seeders"] = int(it.get("_seeders") or 0)
        clean["leechers"] = int(it.get("_leechers") or 0)
        _piratebay_cache[clean["source_id"]] = clean
        out.append(clean)
    return out


def get_piratebay_book(id):
    rid = str(id)
    rec = _piratebay_cache.get(rid)
    if rec:
        return rec
    return {
        "source": "piratebay",
        "source_id": rid,
        "title": rid,
        "author": "Unknown Author",
        "narrator": "",
        "duration_sec": None,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }



def _find_any_record(source, id):
    """Find a cached record for any native source (torrent-like + ABB/PirateBay)."""
    rid = str(id)
    for cache, key in (
        (_native_cache, f"{source}:{rid}"),
        (_magnet_cache, rid),
        (_piratebay_cache, rid),
        (_abb_cache, rid),
    ):
        rec = cache.get(key)
        if rec:
            return rec
    return None


# ---------------------------------------------------------------------------
# TorBox (optional): fetch torrents through a TorBox account instead of aria2c
# ---------------------------------------------------------------------------
#
# Off by default. When on, TorBox downloads the torrent on its servers and Reverb
# fetches only the audio files over HTTPS into the same temp folder aria2c would
# have used, so grouping, M4B conversion and placement are unchanged.
#
# Modes:
#   "smart"   TorBox when it already has the torrent cached, otherwise aria2c,
#             and TorBox again if aria2c fails (no seeders, stalls, times out).
#   "cached"  TorBox only for cached torrents; everything else uses aria2c.
#   "always"  Every torrent goes through TorBox (aria2c is not used at all).
#
# The API key is write-only in /api/settings. Download links from /requestdl carry
# the key as ?token=, so neither those URLs nor the CDN links they return are ever
# logged or stored.

TORBOX_API = os.environ.get("REVERB_TORBOX_API", "https://api.torbox.app").strip().rstrip("/")
TORBOX_MODES = ("smart", "cached", "always")
_TORBOX_UA = "Reverb/%s (+https://github.com/rusty4444/reverb-downloader)" % APP_VERSION
_TORBOX_POLL_SECS = 5
_TORBOX_MAX_WAIT = 12 * 3600
_TORBOX_EXTRA_EXTS = {".jpg", ".jpeg", ".png", ".cue"}
_torbox_cached_memo = {}   # info-hash -> (checked_at, bool)
_TORBOX_MEMO_TTL = 1800
_torbox_memo_lock = threading.Lock()


class TorBoxError(RuntimeError):
    def __init__(self, message, code="", status=0, retry_after=0):
        super().__init__(message)
        self.code = code or ""
        self.status = status or 0
        self.retry_after = retry_after or 0


def torbox_config():
    """The saved TorBox settings, or None when TorBox is off or has no key."""
    cfg = get_settings().get("torbox") or {}
    if not cfg.get("enabled") or not cfg.get("apiKey"):
        return None
    return cfg


def _torbox_request(method, path, key, params=None, json_body=None, form=None, timeout=60, auth_header=True):
    """Call the TorBox API and return its `data`. Raises TorBoxError with TorBox's
    own user-facing `detail` on failure. The key never appears in an error."""
    url = TORBOX_API + path
    if params:
        url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}, doseq=True)
    headers = {"User-Agent": _TORBOX_UA, "Accept": "application/json"}
    if auth_header:
        headers["Authorization"] = "Bearer " + key
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif form is not None:
        boundary = "----reverb" + secrets.token_hex(12)
        buf = io.BytesIO()
        for name, value in form.items():
            if value is None:
                continue
            buf.write(("--%s\r\n" % boundary).encode())
            if isinstance(value, tuple):  # (filename, bytes, content type)
                fname, blob, ctype = value
                buf.write(('Content-Disposition: form-data; name="%s"; filename="%s"\r\n' % (name, fname)).encode())
                buf.write(("Content-Type: %s\r\n\r\n" % ctype).encode())
                buf.write(blob)
            else:
                buf.write(('Content-Disposition: form-data; name="%s"\r\n\r\n' % name).encode())
                buf.write(str(value).encode("utf-8"))
            buf.write(b"\r\n")
        buf.write(("--%s--\r\n" % boundary).encode())
        data = buf.getvalue()
        headers["Content-Type"] = "multipart/form-data; boundary=%s" % boundary
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    status, raw, hdrs = 0, b"", {}
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status, raw, hdrs = r.status, r.read(), dict(r.headers)
            break
        except urllib.error.HTTPError as e:
            status, hdrs = e.code, dict(e.headers or {})
            try:
                raw = e.read()
            except Exception:
                raw = b""
            break
        except (urllib.error.URLError, OSError):
            if attempt:
                raise TorBoxError("Could not reach TorBox.", "NETWORK")
            time.sleep(2)
    try:
        body = json.loads(raw.decode("utf-8", "replace")) if raw else {}
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}
    if status == 200 and body.get("success", True) is not False:
        return body.get("data")
    detail = str(body.get("detail") or "").strip() or ("TorBox answered with error %s." % status)
    try:
        retry_after = int(float(hdrs.get("Retry-After") or hdrs.get("retry-after") or 0))
    except (TypeError, ValueError):
        retry_after = 0
    raise TorBoxError(detail[:300], str(body.get("error") or ""), status, retry_after)


def torbox_test(api_key=None):
    """Settings page check: is the key accepted? Blank key = the saved one."""
    key = str(api_key or "").strip() or str((get_settings().get("torbox") or {}).get("apiKey") or "")
    if not key:
        return {"ok": False, "error": "Enter a TorBox API key first."}
    try:
        me = _torbox_request("GET", "/v1/api/user/me", key, timeout=20) or {}
    except TorBoxError as e:
        if e.status == 401:
            return {"ok": False, "error": "TorBox did not accept that API key."}
        return {"ok": False, "error": str(e)}
    out = {"ok": True, "email": str(me.get("email") or "")}
    if me.get("premium_expires_at"):
        out["premium_expires_at"] = str(me.get("premium_expires_at"))
    return out


_B32_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"


def _btih_from_magnet(magnet):
    """Lower-case hex info-hash from a magnet link (hex or base32 form), or ''."""
    m = re.search(r"urn:btih:([A-Za-z0-9]+)", str(magnet or ""))
    if not m:
        return ""
    h = m.group(1)
    if len(h) == 40 and re.fullmatch(r"[0-9A-Fa-f]{40}", h):
        return h.lower()
    if len(h) == 32:
        try:
            return base64.b32decode(h.upper()).hex()
        except (binascii.Error, ValueError):
            return ""
    return ""


def _torrent_info_hash(blob):
    """SHA-1 info-hash of a .torrent file (hash of its bencoded `info` dict), or ''."""
    def _skip(i):
        c = blob[i:i + 1]
        if c == b"i":
            return blob.index(b"e", i) + 1
        if c in (b"l", b"d"):
            i += 1
            while blob[i:i + 1] != b"e":
                i = _skip(i)
            return i + 1
        colon = blob.index(b":", i)
        return colon + 1 + int(blob[i:colon])
    try:
        if blob[:1] != b"d":
            return ""
        i = 1
        while blob[i:i + 1] != b"e":
            colon = blob.index(b":", i)
            klen = int(blob[i:colon])
            key = blob[colon + 1:colon + 1 + klen]
            i = colon + 1 + klen
            end = _skip(i)
            if key == b"info":
                return hashlib.sha1(blob[i:end]).hexdigest()
            i = end
    except (ValueError, IndexError):
        return ""
    return ""


_TORBOX_TORRENT_SOURCES = ("knaben", "limetorrents", "audiobookbay", "piratebay", "magnet")


def _record_info_hash(rec, resolve=False):
    """Info-hash for a torrent search result. With resolve=True, AudioBook Bay and
    LimeTorrents detail pages are fetched (cached) when the listing had no hash."""
    if not rec:
        return ""
    src = str(rec.get("source") or "")
    target = str(rec.get("audio_url") or "").strip()
    h = _btih_from_magnet(target) if target.startswith("magnet:") else ""
    if h or not resolve or not target:
        return h
    if src == "audiobookbay":
        return (_abb_detail_info(str(rec.get("source_id") or ""), target) or "").lower()
    if src in _INDEXER_DETAIL_SOURCES:
        return _btih_from_magnet(_indexer_details_magnet(target))
    return ""


def torbox_check_cached(hashes, key):
    """Set of the given info-hashes that TorBox already has cached."""
    want = sorted({str(h).lower() for h in hashes if h})
    now = time.time()
    found, ask = set(), []
    with _torbox_memo_lock:
        for h in want:
            memo = _torbox_cached_memo.get(h)
            if memo and now - memo[0] < _TORBOX_MEMO_TTL:
                if memo[1]:
                    found.add(h)
            else:
                ask.append(h)
    for i in range(0, len(ask), 100):
        chunk = ask[i:i + 100]
        data = _torbox_request("POST", "/v1/api/torrents/checkcached", key,
                               params={"format": "object", "list_files": "false"},
                               json_body={"hashes": chunk}, timeout=30) or {}
        got = set()
        if isinstance(data, dict):
            got = {str(k).lower() for k in data.keys()} | {str((v or {}).get("hash") or "").lower() for v in data.values() if isinstance(v, dict)}
        elif isinstance(data, list):
            got = {str((v or {}).get("hash") or "").lower() for v in data if isinstance(v, dict)}
        with _torbox_memo_lock:
            for h in chunk:
                _torbox_cached_memo[h] = (now, h in got)
        found |= {h for h in chunk if h in got}
    return found


def torbox_cached_for_items(items, budget=15.0):
    """Badge lookup for search results: [{source, source_id}] -> per-item cached flag.
    `cached` is None when the item's hash could not be worked out in time."""
    cfg = torbox_config()
    if not cfg:
        return {"enabled": False, "results": []}
    picked = []
    for it in (items or [])[:80]:
        if not isinstance(it, dict):
            continue
        src, sid = str(it.get("source") or ""), str(it.get("source_id") or "")
        if src in _TORBOX_TORRENT_SOURCES and sid:
            picked.append((src, sid))
    hashes = {}

    def _resolve(pair):
        return pair, _record_info_hash(_find_any_record(*pair), resolve=True)

    if picked:
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=6)
        futs = [pool.submit(_resolve, p) for p in picked]
        try:
            for fut in concurrent.futures.as_completed(futs, timeout=budget):
                try:
                    pair, h = fut.result()
                    if h:
                        hashes[pair] = h
                except Exception:
                    pass
        except concurrent.futures.TimeoutError:
            pass
        pool.shutdown(wait=False, cancel_futures=True)
    try:
        cached = torbox_check_cached(hashes.values(), cfg["apiKey"]) if hashes else set()
    except TorBoxError as e:
        return {"enabled": True, "error": str(e), "results": []}
    results = []
    for src, sid in picked:
        h = hashes.get((src, sid))
        results.append({"source": src, "source_id": sid, "cached": (h in cached) if h else None})
    return {"enabled": True, "results": results}


def _torbox_find_by_hash(key, info_hash):
    rows = _torbox_request("GET", "/v1/api/torrents/mylist", key,
                           params={"bypass_cache": "true", "limit": 1000}, timeout=30) or []
    for t in rows if isinstance(rows, list) else []:
        if str(t.get("hash") or "").lower() == info_hash:
            return t
    return None


def _torbox_add(d, key, target, only_if_cached=False):
    """Add the torrent to TorBox; returns (torrent_id or None, hash). None id with
    a hash means TorBox queued it behind the account's active-download limit."""
    form = {"seed": "3", "allow_zip": "false", "name": (d.get("title") or "")[:190] or None}
    if only_if_cached:
        form["add_only_if_cached"] = "true"
    if target.startswith("magnet:"):
        form["magnet"] = target
    else:
        form["file"] = ("job.torrent", Path(target).read_bytes(), "application/x-bittorrent")
    for attempt in range(4):
        try:
            data = _torbox_request("POST", "/v1/api/torrents/createtorrent", key, form=form, timeout=120) or {}
            tid = data.get("torrent_id")
            return (int(tid) if tid not in (None, "") else None), str(data.get("hash") or "").lower()
        except TorBoxError as e:
            if e.code == "RATE_LIMIT_EXCEEDED" and attempt < 3:
                wait = max(60, min(3600, e.retry_after or 600))
                update_download(d["id"], detail="TorBox: hourly add limit reached, trying again in %d min" % max(1, wait // 60))
                time.sleep(wait)
                continue
            raise


def _torbox_delete(key, torrent_id):
    try:
        _torbox_request("POST", "/v1/api/torrents/controltorrent", key,
                        json_body={"torrent_id": int(torrent_id), "operation": "delete"}, timeout=30)
    except Exception as e:
        logging.info("TorBox delete of %s failed: %s", torrent_id, e)


def torbox_forget(d):
    """Remove a download's torrent from the TorBox account (best effort)."""
    tid = str((d or {}).get("torbox_id") or "").strip()
    cfg = get_settings().get("torbox") or {}
    if tid and cfg.get("apiKey"):
        _torbox_delete(cfg["apiKey"], tid)


def _fmt_rate(bps):
    s = _fmt_size_short(bps)
    return (s + "/s") if s else ""


def _sleep_cancellable(seconds, dl_id=None):
    end = time.monotonic() + float(seconds)
    while True:
        _check_cancelled(dl_id)
        rem = end - time.monotonic()
        if rem <= 0:
            return
        time.sleep(min(0.5, rem))


def _torbox_wait(d, key, torrent_id, info_hash):
    """Poll TorBox until the torrent's files are ready; returns the torrent object."""
    start = time.monotonic()
    while True:
        _check_cancelled(d["id"])
        if time.monotonic() - start > _TORBOX_MAX_WAIT:
            raise RuntimeError("TorBox did not finish this torrent within 12 hours")
        if torrent_id is None:
            if not info_hash:
                raise TorBoxError("TorBox queued the torrent but gave no hash to follow it by.")
            t = _torbox_find_by_hash(key, info_hash)
            if not t:
                update_download(d["id"], detail="TorBox: queued behind your account's active downloads")
                _sleep_cancellable(15, d["id"])
                continue
            torrent_id = int(t["id"])
            update_download(d["id"], torbox_id=str(torrent_id))
        try:
            t = _torbox_request("GET", "/v1/api/torrents/mylist", key,
                                params={"id": torrent_id, "bypass_cache": "true"}, timeout=30) or {}
        except TorBoxError as e:
            if e.status == 404:
                raise TorBoxError("The torrent is no longer in your TorBox account.", "ITEM_NOT_FOUND", 404)
            if e.status in (429, 500, 502, 503) or e.code == "NETWORK":
                _sleep_cancellable(max(_TORBOX_POLL_SECS, min(120, e.retry_after or 15)), d["id"])
                continue
            raise
        if isinstance(t, list):
            t = t[0] if t else {}
        state = str(t.get("download_state") or "").strip()
        low = state.lower()
        if t.get("download_present") and (t.get("download_finished") or t.get("files")):
            return t
        if "error" in low or "failed" in low:
            raise TorBoxError("TorBox could not download this torrent (%s)" % state, "TORBOX_STATE")
        try:
            pct = max(0, min(99, int(float(t.get("progress") or 0) * 100)))
        except (TypeError, ValueError):
            pct = 0
        parts = ["TorBox: %s %d%%" % ((state or "downloading").split(" (")[0], pct)]
        rate = _fmt_rate(int(t.get("download_speed") or 0))
        if rate:
            parts.append(rate)
        if t.get("seeds") is not None:
            parts.append("%s seeders" % t.get("seeds"))
        try:
            eta = int(t.get("eta") or 0)
        except (TypeError, ValueError):
            eta = 0
        if 0 < eta < 864000:
            parts.append("~%s left" % (("%dh%02dm" % (eta // 3600, eta % 3600 // 60)) if eta >= 3600 else ("%dm%02ds" % (eta // 60, eta % 60))))
        update_download(d["id"], progress_pct=pct, detail=" · ".join(parts))
        _sleep_cancellable(_TORBOX_POLL_SECS, d["id"])


def _torbox_pick_files(files):
    """Audio files (or archives when there is no audio) plus small extras such as covers."""
    def _ext(f):
        return Path(str(f.get("short_name") or f.get("name") or "")).suffix.lower()
    audio = [f for f in files if _ext(f) in _IRC_AUDIO_EXTS]
    main = audio or [f for f in files if _ext(f) in _IRC_ARCHIVE_EXTS]
    extras = [f for f in files if _ext(f) in _TORBOX_EXTRA_EXTS and int(f.get("size") or 0) < 25 * 1024 * 1024]
    return main, extras


def _torbox_rel_path(f):
    """Safe relative path for a TorBox file, keeping the torrent's own folders."""
    raw = str(f.get("name") or f.get("short_name") or "file").replace("\\", "/")
    parts = [p for p in raw.split("/") if p not in ("", ".", "..")]
    parts = [re.sub(r'[\x00-\x1f<>:"|?*]', "_", p)[:200] for p in parts] or ["file"]
    return Path(*parts)


def _torbox_fetch_file(d, key, torrent_id, f, dest, progress):
    """Fetch one TorBox file using the shared resumable HTTP helper.

    `progress(file_done_bytes)` reports cumulative bytes written for this file.
    Signed requestdl links are never logged or written to metadata.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    want = int(f.get("size") or 0)
    res_key = f"torbox:{torrent_id}:{f.get('id')}:{want}"
    if _http_file_is_verified_complete(dest, resource_key=res_key, expected_size=want or None):
        progress(dest.stat().st_size)
        return

    last_err = None
    for attempt in range(4):
        _check_cancelled(d["id"])
        # requestdl takes the key as ?token= (documented); the URL is never logged.
        link = _torbox_request("GET", "/v1/api/torrents/requestdl", key, params={
            "token": key, "torrent_id": torrent_id, "file_id": f.get("id"), "zip_link": "false",
        }, timeout=60, auth_header=False)
        if not isinstance(link, str) or not link.startswith("http"):
            raise TorBoxError("TorBox gave no download link for %s" % _torbox_rel_path(f).name)
        try:
            _http_download_resumable(
                link,
                dest,
                dl_id=d["id"],
                resource_key=res_key,
                expected_size=want or None,
                on_progress=lambda done_b, _tot: progress(done_b),
                timeout=TIMEOUT,
                allow_insecure=False,
            )
            return
        except _DownloadCancelled:
            raise
        except Exception as e:
            last_err = e
            if attempt == 3:
                raise RuntimeError("TorBox file download failed: %s" % _safe_err_text(e))
        _sleep_cancellable(3 * (attempt + 1), d["id"])
    raise RuntimeError("TorBox file download was incomplete: %s (%s)" % (
        _torbox_rel_path(f).name, _safe_err_text(last_err)
    ))


def _torbox_download(d, target, dl_dir, cfg, only_if_cached=False):
    """Get the torrent's audio into dl_dir through TorBox. Returns True when done,
    False when only_if_cached is set and TorBox does not have it cached."""
    dl_dir = Path(dl_dir)
    dl_dir.mkdir(parents=True, exist_ok=True)
    key = cfg["apiKey"]
    info_hash = _btih_from_magnet(target) if target.startswith("magnet:") else ""
    if not info_hash and not target.startswith("magnet:"):
        try:
            info_hash = _torrent_info_hash(Path(target).read_bytes())
        except OSError:
            info_hash = ""
    torrent_id = None
    fresh_row = get_download(d["id"]) or d
    prev = str(fresh_row.get("torbox_id") or d.get("torbox_id") or "").strip()
    if prev.isdigit():
        # A Retry (or restart) carries on with the torrent already in the account.
        try:
            t = _torbox_request("GET", "/v1/api/torrents/mylist", key,
                                params={"id": int(prev), "bypass_cache": "true"}, timeout=30)
            if t:
                torrent_id = int(prev)
        except TorBoxError as e:
            if e.status != 404:
                raise
    if torrent_id is None:
        update_download(d["id"], detail="TorBox: checking cache…" if only_if_cached else "TorBox: adding torrent…")
        try:
            torrent_id, h = _torbox_add(d, key, target, only_if_cached=only_if_cached)
        except TorBoxError as e:
            if only_if_cached and (e.code == "DOWNLOAD_NOT_CACHED" or e.status == 404):
                return False
            if e.code == "DUPLICATE_ITEM" and info_hash:
                t = _torbox_find_by_hash(key, info_hash)
                if not t:
                    raise
                torrent_id, h = int(t["id"]), info_hash
            else:
                raise
        info_hash = h or info_hash
        if torrent_id is not None:
            update_download(d["id"], torbox_id=str(torrent_id))
    t = _torbox_wait(d, key, torrent_id, info_hash)
    torrent_id = int(t.get("id") or torrent_id)
    update_download(d["id"], torbox_id=str(torrent_id))
    files = [f for f in (t.get("files") or []) if isinstance(f, dict)]
    main, extras = _torbox_pick_files(files)
    if not main:
        raise RuntimeError("The torrent on TorBox has no supported audio files")
    total = sum(int(f.get("size") or 0) for f in main) or 0
    file_done = [0] * len(main)
    for idx0, f in enumerate(main):
        dest = dl_dir / _torbox_rel_path(f)
        want = int(f.get("size") or 0)
        res_key = f"torbox:{torrent_id}:{f.get('id')}:{want}"
        if _http_file_is_verified_complete(dest, resource_key=res_key, expected_size=want or None):
            file_done[idx0] = dest.stat().st_size
        else:
            part_p = dest.with_name(dest.name + ".part")
            if part_p.exists():
                try:
                    file_done[idx0] = part_p.stat().st_size
                except OSError:
                    pass
    initial_done = sum(file_done)
    state = {"last": 0.0, "t0": time.monotonic()}
    n = len(main)

    def _progress_for(idx):
        idx0 = idx - 1

        def _p(cur_file_bytes):
            file_done[idx0] = max(0, int(cur_file_bytes))
            now = time.monotonic()
            done_all = sum(file_done)
            if now - state["last"] < 1.5 and (not total or done_all < total):
                return
            state["last"] = now
            pct = min(99, int(done_all * 100 / total)) if total else None
            transferred = max(0, done_all - initial_done)
            rate = _fmt_rate(int(transferred / max(1.0, now - state["t0"]))) if transferred else ""
            detail = "TorBox: fetching file %d/%d" % (idx, n)
            if pct is not None:
                detail += " · %d%%" % pct
            if rate:
                detail += " · " + rate
            update_download(d["id"], progress_pct=pct, detail=detail)
        return _p

    for i, f in enumerate(main, 1):
        _check_cancelled(d["id"])
        _torbox_fetch_file(d, key, torrent_id, f, dl_dir / _torbox_rel_path(f), _progress_for(i))
    for f in extras:
        _check_cancelled(d["id"])
        try:
            _torbox_fetch_file(d, key, torrent_id, f, dl_dir / _torbox_rel_path(f), lambda _x: None)
        except _DownloadCancelled:
            raise
        except Exception:
            pass
    return True


def _torbox_detail_error(e):
    msg = str(e)
    return msg if msg.lower().startswith("torbox") else "TorBox: " + msg



# ---------------------------------------------------------------------------
# Multi-book torrent handling
# ---------------------------------------------------------------------------

# Matches chapter-ish markers in a basename: "Chapter 1", "ch 12", "Part 01",
# "Episode 2", "Vol 3", etc. The number is captured for the record (not required).
_CHAPTER_RE = re.compile(
    r"(?i)\b(?:chapter|ch|part|episode|ep|lesson|song|track|album|book|volume|vol)[.:\-\s_]*(\d{1,4})"
)


def _common_audio_ancestor(audio_files):
    """Deepest directory shared by all files (as a Path), or None."""
    paths = [Path(p).resolve() for p in audio_files]
    common = paths[0].parent
    for p in paths[1:]:
        while True:
            try:
                p.relative_to(common)
                break
            except ValueError:
                new_common = common.parent
                if new_common == common:
                    return None
                common = new_common
    return common


_TRACK_NUM_EDGES_RE = re.compile(r"^(?:[\s._\-\[\]()#]*\d{1,4})+[\s._\-\[\]()]*|[\s._\-\[\]()#]*\d{1,4}[\s._\-\[\]()]*$")


def _flat_groups(audio_files, fallback_title=""):
    """Group flat files by their inferred book stem.

    Files without any chapter marker are their own book (title = filename).
    Files sharing an empty stem (pure chapters) are grouped into one book;
    its title falls back to the torrent title, then the first file's stem.
    """
    by_key = {}
    order = []
    for p in audio_files:
        name = p.stem
        stem = ""
        m = _CHAPTER_RE.search(name)
        if m:
            stem = name[:m.start()].rstrip(" -_.:\t").strip()
        else:
            stem = name  # no chapter marker -> the filename is the book title
        # Track numbers are not titles: "01 - Chapter 1" and "Dune 02" must not
        # become books called "01" or split from "Dune 01".
        stem = _TRACK_NUM_EDGES_RE.sub("", stem).strip()
        key = stem.lower() if stem else "__chaptered__"
        if key not in by_key:
            by_key[key] = {"title": stem or fallback_title or p.stem, "files": []}
            order.append(key)
        by_key[key]["files"].append(p)
    return [(by_key[k]["title"], by_key[k]["files"]) for k in order]


def _torrent_book_groups(audio_files, dl_dir, fallback_title=""):
    """Split collection torrents into one book per group, preserving natural order.

    A torrent is "multiple books" when its audio files live in distinct
    top-level folders, or when flat filenames reveal distinct book names
    (e.g. "Dune.mp3" vs "Foundation.mp3", or "Dune - Chapter 1.mp3" /
    "Foundation - Chapter 1.mp3"). Files that only differ by chapter are a
    single book.

    Returns a list of (book_title, [files]) in natural sort order.
    """
    if not audio_files:
        return []

    common = _common_audio_ancestor(audio_files) or Path(dl_dir).resolve()
    parts = [Path(p).resolve().relative_to(common).parts for p in audio_files]
    tops = list(dict.fromkeys(p[0] for p in parts if p))

    # All files directly in the common directory (flat torrent).
    if all(len(p) == 1 for p in parts):
        return _flat_groups(audio_files, fallback_title)

    # Multiple distinct top-level paths -> one book per top-level folder/entry.
    if len(tops) > 1:
        groups = {}
        order = []
        for p, r in zip(audio_files, parts):
            key = r[0]
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(p)
        titles = []
        for key in order:
            if (common / key).is_dir():
                titles.append((key, groups[key]))
            else:
                titles.append((Path(key).stem, groups[key]))
        return titles

    # Single top-level entry:
    wrapper = tops[0]
    if not (common / wrapper).is_dir():
        # Files live inside the wrapper. Look one level down for subfolders.
        return _flat_groups(audio_files, fallback_title)
    # Wrapper directory with subfolders -> one book per subfolder.
    sub_keys = []
    seen = set()
    for r in parts:
        if len(r) >= 2 and (common / wrapper / r[1]).is_dir():
            k = r[1]
            if k not in seen:
                seen.add(k)
                sub_keys.append(k)
    if len(sub_keys) > 1:
        groups = {}
        order = []
        for p, r in zip(audio_files, parts):
            key = r[1] if len(r) >= 2 and (common / wrapper / r[1]).is_dir() else wrapper
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(p)
        return [(k, groups[k]) for k in order]
    # Wrapper with no subfolders -> flat heuristic inside it.
    return _flat_groups(audio_files, fallback_title)


def _prepare_collection_book(d, author, group_title, files, conv_dir, fmt):
    """Prepare one book (verify/convert while keeping workspace inputs intact).

    Returns (placements, first_path, first_fmt, detail) where placements is a list
    of (src_path, dest_path) pairs ready for non-destructive atomic placement.
    """
    title = sanitize_filename(group_title or "audiobook")
    files = sorted(files, key=_natural_sort_key)

    if len(files) == 1:
        single = files[0]
        sext = single.suffix.lower()
        _verify_audio(single)
        if sext in (".m4b", ".m4a"):
            out_path = book_output_path(author, title, "m4b")
            return [(single, out_path)], str(out_path), "m4b", "Done"

        if sext == ".mp3":
            total = _probe_duration(single)
            embedded = _embedded_chapter_boundaries(single)
            has_chapters = bool(embedded and (not total or embedded[-1] <= total * 1.15))
            if fmt == "m4b" and not has_chapters:
                update_download(d["id"], status="converting", detail="Converting to M4B", progress_pct=0)
                tmp_m4b = Path(conv_dir) / ("out_" + hashlib.sha1(str(single).encode("utf-8")).hexdigest()[:12] + ".m4b")
                chapters = _detect_chapters(single, total_sec=total)
                _convert_to_m4b(single, title, author, d.get("narrator", ""),
                                d.get("cover_url", ""), tmp_m4b, chapters=chapters, work_dir=conv_dir)
                _verify_audio(tmp_m4b)
                out_path = book_output_path(author, title, "m4b")
                return [(tmp_m4b, out_path)], str(out_path), "m4b", ("Done (%d chapters)" % (len(chapters) + 1) if chapters else "Done")
            out_path = book_output_path(author, title, "mp3")
            return [(single, out_path)], str(out_path), "mp3", ("Done (%d chapters)" % (len(embedded) + 1) if has_chapters else "Done")

        out_ext = sext.lstrip(".") or "mp3"
        out_path = book_output_path(author, title, out_ext)
        return [(single, out_path)], str(out_path), out_ext, "Done"

    # Multiple files = chapters; map into the book folder without moving yet.
    _verify_audio(files[0])
    book_dir = book_output_path(author, title, "mp3").parent
    placements = []
    used_names = set()
    first_out = None
    for idx, af in enumerate(files, 1):
        dest_name = sanitize_filename(af.name)
        if dest_name.lower() in used_names:
            dest_name = f"{idx:03d} - {dest_name}"
        used_names.add(dest_name.lower())
        dest = book_dir / dest_name
        placements.append((af, dest))
        if first_out is None:
            first_out = dest
    first_fmt = first_out.suffix.lstrip(".").lower() if first_out else "mp3"
    return placements, str(first_out), first_fmt, "Done (%d files)" % len(files)


def _place_collection_book(d, author, group_title, files, tmp_dir, fmt):
    """Place one book non-destructively and return (path, format, size, detail)."""
    conv_dir = Path(tmp_dir) / "conv"
    conv_dir.mkdir(parents=True, exist_ok=True)
    placements, first_path, first_fmt, detail = _prepare_collection_book(d, author, group_title, files, conv_dir, fmt)
    total_bytes = 0
    for src_p, dest in placements:
        _place_file_atomic(src_p, dest)
        total_bytes += Path(dest).stat().st_size
    return first_path, first_fmt, total_bytes, detail


class DownloadFailure(RuntimeError):
    """Safe, actionable failure contract shared by web and app queue clients."""
    def __init__(self, code, message, hint, retryable=True, diagnostic=""):
        super().__init__(message)
        self.code, self.hint, self.retryable = code, hint, retryable
        self.diagnostic = _safe_download_diagnostic(diagnostic)


def _safe_download_diagnostic(value):
    text = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", str(value or ""))
    text = re.sub(r"(?i)\b(?:https?|ftp|magnet):[^\s<>\"']+", "[URL redacted]", text)
    text = re.sub(r"(?i)\b(?:token|api[_-]?key|password|authorization)\s*[=:]\s*[^\s,;]+", "[credential redacted]", text)
    return " ".join(text.split())[:600]


def _aria2_failure(exit_code, lines=(), *, timed_out=False, metadata=False, peers=None):
    """Use aria2's documented exit code, not its misleading 'see log file' footer."""
    useful = [line for line in lines if re.search(r"errorCode=|\[ERROR\]|Exception:|failed|denied|not enough|timed? ?out", line, re.I)
              and not re.search(r"if there are any errors|see the log file|error occurred", line, re.I)]
    diagnostic = " | ".join(useful[-4:]) or f"aria2 exited with code {exit_code}"
    lower = diagnostic.lower()
    saved = "Saved torrent pieces are kept. Retry continues after checking them."
    if "no space left" in lower or exit_code == 9:
        return DownloadFailure("disk_full", "Not enough disk space to finish the download.", "Free space on the config/download and audiobook library volumes, then Retry. " + saved, False, diagnostic)
    if "permission denied" in lower or exit_code in (15, 16, 18):
        return DownloadFailure("storage_access", "Cannot access the download folder.", "Check folder permissions and that the storage volume is mounted, then Retry. " + saved, False, diagnostic)
    # A benign IPv6 warning must not override the actual process timeout/error.
    # Only an actual address conflict is a busy lane, not unsupported IPv6.
    port_busy = "address already in use" in lower or "address in use" in lower
    if exit_code == 1 and port_busy:
        return DownloadFailure("torrent_port", "The torrent client could not open its listening port.", "Reverb will wait and retry automatically when the torrent port is available. " + saved, True, diagnostic)
    if "unrecognized uri or unsupported protocol" in lower:
        return DownloadFailure("torrent_invalid", "The source is not a valid torrent file or supported download link.", "Search again for a valid release; the source may have returned an HTML error page instead of a torrent.", False, diagnostic)
    if timed_out or exit_code in (2, 5) or "bt-stop-timeout" in lower:
        if metadata:
            return DownloadFailure("torrent_metadata_timeout", "Timed out waiting for torrent metadata.", "No peer supplied the torrent's file list in time. Retry later or choose a different release; an indexer's seeder count may be stale.", True, diagnostic)
        if peers == 0:
            return DownloadFailure("torrent_no_peers", "No torrent peers connected before the timeout.", "Retry later or choose another release. No connected peers does not prove the torrent has no seeds. " + saved, True, diagnostic)
        return DownloadFailure("torrent_timeout", "The torrent stopped making progress or exceeded its time limit.", "The swarm may be slow or incomplete. Retry later or choose another release. " + saved, True, diagnostic)
    table = {
        3: ("source_missing", "The torrent or download link was not found.", "Search again for a current release; this link may have been removed.", False),
        4: ("source_missing", "The download source repeatedly returned not found.", "Search again for a current release.", False),
        6: ("network", "A network connection failed during the torrent download.", "Check the server's internet connection and firewall, then Retry. " + saved, True),
        7: ("torrent_interrupted", "The torrent client stopped before the download finished.", "Retry to continue from saved pieces. If this repeats, check whether the server or torrent process is being stopped.", True),
        8: ("resume_unsupported", "The remote server refused a partial download request.", "Try again or choose a different source. Reverb will not append incompatible bytes.", True),
        10: ("torrent_checkpoint", "The torrent does not match its saved resume state.", "Keep the partial files and try the original release. Do not replace its torrent with a different one.", False),
        11: ("torrent_duplicate", "The torrent client already has this file active.", "Wait for the existing transfer to finish before retrying.", True),
        12: ("torrent_duplicate", "The torrent client already has this torrent active.", "Wait for the existing transfer to finish before retrying.", True),
        13: ("torrent_file_exists", "An existing file prevented the torrent from starting.", "Check the saved download files; do not delete useful partial data unless you want to start over.", False),
        14: ("storage_io", "The torrent client could not rename a file.", "Check free space, folder permissions and disk health, then Retry.", False),
        17: ("storage_io", "A disk read or write failed.", "Check the storage volume and disk health before retrying. " + saved, False),
        19: ("dns", "A download or tracker hostname could not be resolved.", "Check the server's DNS and internet connection, then Retry.", True),
        22: ("source_response", "The source returned an invalid download response.", "Retry later or choose a different release.", True),
        23: ("source_redirect", "The source redirected too many times.", "Search again or try a different source.", False),
        24: ("source_auth", "The download source requires authorisation or rejected access.", "Check provider settings or choose a different release.", False),
        25: ("torrent_invalid", "The source did not return a valid torrent file.", "The link may be an error page or blocked by the source. Search again or choose another release.", False),
        26: ("torrent_invalid", "The torrent file is corrupt or incomplete.", "Search again for another release.", False),
        27: ("magnet_invalid", "The magnet link is invalid.", "Search again for a valid release.", False),
        28: ("torrent_client_config", "The installed torrent client rejected an option.", "Check the installed aria2 version and server logs; retrying the same configuration will not fix this.", False),
        29: ("source_busy", "The download source is temporarily overloaded.", "Wait a few minutes, then Retry. " + saved, True),
        32: ("torrent_integrity", "Downloaded data failed its integrity check.", "Retry to recheck and replace damaged pieces. If repeated, choose another release or check disk health.", True),
    }
    if exit_code in table:
        code, message, hint, retryable = table[exit_code]
        return DownloadFailure(code, message, hint, retryable, diagnostic)
    return DownloadFailure("torrent_failed", "The torrent client failed before the download completed.", "Retry from saved pieces, or choose another release if the same error returns. See the diagnostic below for the client error.", True, diagnostic)


def _download_failure_fields(exc, row):
    """Persist public failure metadata without leaking source tokens/URLs."""
    phase = "conversion" if row.get("status") == "converting" else "download"
    if isinstance(exc, DownloadFailure):
        failure = exc
    else:
        safe = _safe_download_diagnostic(exc)
        lower = safe.lower()
        if isinstance(exc, OSError) and getattr(exc, "errno", None) == 28 or "no space left" in lower:
            failure = DownloadFailure("disk_full", "Not enough disk space to finish this job.", "Free space on the download and library volumes, then Retry. Saved inputs are retained.", False, safe)
        elif isinstance(exc, PermissionError):
            failure = DownloadFailure("storage_access", "Cannot read or write the download files.", "Check storage permissions and mounts, then Retry.", False, safe)
        elif phase == "conversion":
            failure = DownloadFailure("conversion_failed", "Audio conversion or final placement failed.", "Downloaded inputs are retained. Check free space and the diagnostic, then Retry to restart processing without fetching completed files again.", False, safe)
        elif isinstance(exc, urllib.error.HTTPError) or re.search(r"HTTP (?:Error )?(?:401|403|404|429|5\d\d)", safe, re.I):
            match = re.search(r"HTTP (?:Error )?(\d{3})", safe, re.I)
            status = getattr(exc, "code", None) or (int(match.group(1)) if match else 0)
            if status in (401, 403):
                failure = DownloadFailure("source_auth", f"The download source refused access (HTTP {status}).", "Refresh the source by searching again, or check provider settings. A signed download link may have expired.", False, safe)
            elif status == 404:
                failure = DownloadFailure("source_missing", "The download link was not found (HTTP 404).", "Search again for a current release or choose another source.", False, safe)
            else:
                failure = DownloadFailure("source_busy", f"The download source returned HTTP {status}.", "Wait and Retry; the source may be rate-limiting requests or temporarily unavailable.", True, safe)
        elif isinstance(exc, (TimeoutError, ConnectionError, urllib.error.URLError)) or "timed out" in lower or "incomplete" in lower or "truncated" in lower:
            failure = DownloadFailure("network", "The download connection was interrupted or incomplete.", "Check the server's internet connection, then Retry. Partial data is retained and resumed when the source supports it.", True, safe)
        elif "no supported audio" in lower or "no audio files" in lower:
            failure = DownloadFailure("no_audio", "This release contains no supported audiobook audio.", "Choose a different release. Retrying the same files will not add missing audio.", False, safe)
        elif "torbox" in lower:
            failure = DownloadFailure("torbox_failed", "TorBox could not complete this transfer.", "Check TorBox status, account limits and provider settings, then Retry. See the diagnostic for the provider's response.", True, safe)
        else:
            failure = DownloadFailure("download_failed", "The download could not be completed.", "Saved data is retained. Retry, or choose another source if the same error returns.", True, safe)
    return {"status": "failed", "error": _safe_download_diagnostic(str(failure)),
            "error_code": failure.code, "error_hint": failure.hint,
            "error_retryable": int(failure.retryable), "error_diagnostic": failure.diagnostic,
            "detail": f"Failed during {phase}"}

_TORRENT_METADATA_TIMEOUT = 300
_TORRENT_STALL_TIMEOUT = 900


def _aria2_build_cmd(aria_input, dl_dir, extra_args=None):
    """Build a resumable, non-seeding aria2c command preserving control/metadata files."""
    cmd = [
        "aria2c",
        "--dir", str(dl_dir),
        "--continue=true",
        "--auto-file-renaming=false",
        "--allow-overwrite=false",
        "--check-integrity=true",
        "--auto-save-interval=15",
        "--bt-save-metadata=true",
        "--bt-load-saved-metadata=true",
        "--bt-hash-check-seed=false",
        "--seed-time=0",
        "--bt-seed-unverified=false",
        "--enable-dht=true",
        "--disable-ipv6=true",
        "--enable-dht6=false",
        "--enable-peer-exchange=true",
        "--bt-enable-lpd=false",
        "--max-connection-per-server=4",
        "--bt-max-peers=60",
        "--bt-stop-timeout=300",
        "--summary-interval=2",
        "--console-log-level=warn",
        "--file-allocation=none",
        "--follow-torrent=true",
    ]
    if extra_args:
        cmd.extend(extra_args)
    cmd.append(aria_input)
    return cmd


# One built-in torrent transfer at a time. HTTP/TorBox and post-processing do
# not hold this lane; its ownership ends only after aria2 has really exited.
_torrent_lane_cv = threading.Condition()
_torrent_lane_queue = []
_torrent_lane_owner = None
_TORRENT_PORT_RETRY_DELAY = 5.0


def _torrent_lane_acquire(d):
    global _torrent_lane_owner
    ticket = object()
    last_position = None
    with _torrent_lane_cv:
        _torrent_lane_queue.append(ticket)
        try:
            while True:
                _check_cancelled(d["id"])
                if _torrent_lane_owner is None and _torrent_lane_queue[0] is ticket:
                    _torrent_lane_queue.pop(0)
                    _torrent_lane_owner = ticket
                    return ticket
                position = _torrent_lane_queue.index(ticket) + 1
                if position != last_position:
                    last_position = position
                    update_download(d["id"], status="queued", error="", error_code="",
                                    error_hint="", error_diagnostic="",
                                    detail=f"Waiting for torrent slot · queue position {position}")
                _torrent_lane_cv.wait(timeout=.25)
        except BaseException:
            _torrent_lane_queue.remove(ticket)
            _torrent_lane_cv.notify_all()
            raise


def _torrent_lane_release(ticket):
    global _torrent_lane_owner
    with _torrent_lane_cv:
        if _torrent_lane_owner is ticket:
            _torrent_lane_owner = None
            _torrent_lane_cv.notify_all()


def _aria2_download(d, aria_input, dl_dir, extra_args=None):
    ticket = _torrent_lane_acquire(d)
    try:
        while True:
            _check_cancelled(d["id"])
            update_download(d["id"], status="downloading", error="", error_code="",
                            error_hint="", error_diagnostic="", detail="Starting/resuming torrent")
            try:
                return _aria2_download_once(d, aria_input, dl_dir, extra_args=extra_args)
            except DownloadFailure as exc:
                if exc.code != "torrent_port":
                    raise
                # The previous child has been reaped before this exception escapes.
                # An external client can still own the port: keep saved data, wait
                # without a subprocess, and retry automatically rather than fail.
                update_download(d["id"], status="queued", error="", error_code="",
                                error_hint="", error_diagnostic="",
                                detail="Waiting for torrent port · retrying automatically")
                ctrl = _current_ctrl()
                if ctrl is not None:
                    ctrl.cancel_event.wait(_TORRENT_PORT_RETRY_DELAY)
                else:
                    time.sleep(_TORRENT_PORT_RETRY_DELAY)
    finally:
        _torrent_lane_release(ticket)

def _aria2_download_once(d, aria_input, dl_dir, extra_args=None):
    """Resume verified pieces, retain useful errors, and bound stalled/silent clients.

    Slow torrents making progress are NOT killed by a fixed two-hour deadline.
    Metadata has five minutes; a payload with no traffic/progress has fifteen.
    """
    Path(dl_dir).mkdir(parents=True, exist_ok=True)
    cmd = _aria2_build_cmd(aria_input, dl_dir, extra_args=extra_args)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    _register_proc(proc)
    output = queue.Queue(maxsize=256)
    reader_stop = threading.Event()

    def _read_output():
        assert proc.stdout is not None
        try:
            for raw in proc.stdout:
                while not reader_stop.is_set():
                    try:
                        output.put(raw, timeout=.2)
                        break
                    except queue.Full:
                        continue
                if reader_stop.is_set():
                    break
        finally:
            while not reader_stop.is_set():
                try:
                    output.put(None, timeout=.2)
                    break
                except queue.Full:
                    continue

    reader = threading.Thread(target=_read_output, daemon=True)
    reader.start()
    last_lines, error_lines = [], []
    last_emit = 0.0
    start_ts = last_progress = time.monotonic()
    previous_bytes = 0
    peers = None
    metadata = str(aria_input).lower().startswith("magnet:")
    try:
        while True:
            _check_cancelled(d["id"])
            now = time.monotonic()
            if metadata and now - start_ts > _TORRENT_METADATA_TIMEOUT:
                raise _aria2_failure(2, error_lines or last_lines, timed_out=True,
                                     metadata=True, peers=peers)
            if not metadata and now - last_progress > _TORRENT_STALL_TIMEOUT:
                raise _aria2_failure(2, error_lines or last_lines, timed_out=True, peers=peers)
            try:
                raw = output.get(timeout=.5)
            except queue.Empty:
                if proc.poll() is not None and not reader.is_alive():
                    break
                continue
            if raw is None:
                # A client that closes stdout but remains alive must still be bounded.
                if proc.poll() is not None:
                    break
                reader_stop.wait(.1)
                continue
            line = raw.strip()
            if not line:
                continue
            last_lines.append(line)
            last_lines = last_lines[-20:]
            if re.search(r"errorCode=|\[ERROR\]|Exception:|failed|timed? ?out", line, re.I):
                error_lines.append(line)
                error_lines = error_lines[-20:]
            m_pct = re.search(r"\((\d{1,3})%\)", line)
            m_dl = re.search(r"DL:([^\s\]]+)", line)
            m_cn = re.search(r"CN:(\d+)", line)
            m_sd = re.search(r"SD:(\d+)", line)
            m_eta = re.search(r"ETA:([^\s\]]+)", line)
            m_bytes = re.search(r"\s([\d.]+(?:[KMGT]i?)?B)/", line, re.I)
            if m_cn:
                peers = int(m_cn.group(1))
            if m_pct and "[METADATA]" not in line and "CN:" in line:
                if metadata:
                    metadata = False
                    last_progress = now
                downloaded = _parse_size_bytes(m_bytes.group(1).replace("iB", "B")) if m_bytes else 0
                rate = _parse_size_bytes(m_dl.group(1).replace("iB", "B")) if m_dl else 0
                if downloaded > previous_bytes or rate > 0:
                    previous_bytes = max(previous_bytes, downloaded)
                    last_progress = now
                if now - last_emit >= 1.5:
                    last_emit = now
                    pct = min(99, max(0, int(m_pct.group(1))))
                    parts = [f"Downloading {pct}%"]
                    if m_dl:
                        parts.append(f"{m_dl.group(1)}/s")
                    if m_sd and m_cn:
                        seeds = int(m_sd.group(1))
                        parts.append(f"{seeds} seeders / {max(0, int(m_cn.group(1)) - seeds)} leechers")
                    elif m_sd:
                        parts.append(f"{m_sd.group(1)} seeders")
                    elif m_cn:
                        parts.append(f"{peers} peers")
                    if m_eta:
                        parts.append(f"~{m_eta.group(1)} left")
                    update_download(d["id"], progress_pct=pct, detail=" · ".join(parts))
        proc.wait(timeout=5)
        _check_cancelled(d["id"])
        if proc.returncode != 0:
            raise _aria2_failure(proc.returncode, error_lines or last_lines,
                                 metadata=metadata, peers=peers)
    finally:
        # Do not release workspace/worker ownership until the actual writer exits.
        reader_stop.set()
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        reader.join(timeout=2)
        assert proc.stdout is not None
        proc.stdout.close()
        _unregister_proc(proc)

def _torrent_fetch_stage(d, aria_input, aria_dir, torbox_dir, ctx):
    """Fill aria_dir or torbox_dir with the torrent's files: TorBox and/or aria2c, per Settings.

    Returns the payload directory that completed. Keeps aria2c partials intact if smart
    TorBox fallback is attempted.
    """
    tb = torbox_config()
    mode = (tb or {}).get("mode", "smart")
    have_aria = shutil.which("aria2c") is not None
    fresh_row = get_download(d["id"]) or d
    existing_tb_id = str(fresh_row.get("torbox_id") or d.get("torbox_id") or "").strip()

    if tb and (mode == "always" or not have_aria or existing_tb_id):
        ctx["torbox"] = True
        _torbox_download(fresh_row, aria_input, torbox_dir, tb)
        return torbox_dir
    if tb:
        ctx["torbox"] = True
        try:
            if _torbox_download(fresh_row, aria_input, torbox_dir, tb, only_if_cached=True):
                return torbox_dir
        except _DownloadCancelled:
            raise
        except TorBoxError as e:
            # TorBox unreachable or refusing: these modes still have aria2c, so carry on.
            cur_tb = str((get_download(d["id"]) or {}).get("torbox_id") or "")
            if existing_tb_id or cur_tb:
                raise
            logging.info("TorBox cache check failed, using aria2c: %s", _safe_err_text(e))
        ctx["torbox"] = False
    if not have_aria:
        raise RuntimeError("aria2c is not installed in this container")
    if tb:
        update_download(d["id"], detail="Not cached on TorBox, fetching via aria2c…")
    try:
        _aria2_download(d, aria_input, aria_dir)
        return aria_dir
    except _DownloadCancelled:
        raise
    except Exception as e:
        if not (tb and mode == "smart"):
            raise
        # Preserve aria2c partials/control files in aria_dir while trying TorBox in torbox_dir.
        update_download(d["id"], detail="aria2c failed (%s), trying TorBox" % _safe_err_text(e)[:80])
        torbox_dir.mkdir(parents=True, exist_ok=True)
        ctx["torbox"] = True
        _torbox_download(get_download(d["id"]) or d, aria_input, torbox_dir, tb)
        return torbox_dir


def _download_torrent(d):
    """Download a torrent (aria2c and/or TorBox), then place it in the library.
    A TorBox copy is removed from the account once the book is in place."""
    ctx = {"torbox": False}
    try:
        _download_torrent_inner(d, ctx)
    except TorBoxError as e:
        if e.code == "TORBOX_STATE" and (get_settings().get("torbox") or {}).get("removeAfter", True):
            torbox_forget(get_download(d["id"]))
            update_download(d["id"], torbox_id="")
        raise RuntimeError(_torbox_detail_error(e))
    if ctx["torbox"] and (get_settings().get("torbox") or {}).get("removeAfter", True):
        torbox_forget(get_download(d["id"]))
        update_download(d["id"], torbox_id="")


def _torrent_has_payload_files(payload_dir):
    p = Path(payload_dir)
    if not p.is_dir():
        return False
    return any(
        f.is_file() and f.suffix.lower() in (_IRC_AUDIO_EXTS | _IRC_ARCHIVE_EXTS)
        for f in p.rglob("*")
    )


def _download_torrent_inner(d, ctx):
    """Fetch a torrent (see _torrent_fetch_stage), preserve workspace on failure,
    and hand off audio files to Reverb's standard placement / chaptered M4B pipeline."""
    fmt = _dl_format(d)
    tmp_dir = _dl_workspace(d["id"])
    aria_dir = tmp_dir / "bt"
    torbox_dir = tmp_dir / "torbox"
    aria_dir.mkdir(parents=True, exist_ok=True)
    state = _load_dl_state(tmp_dir)

    dl_dir = None
    if state.get("transfer_complete"):
        saved_rel = state.get("payload_dir") or "bt"
        cand = tmp_dir / saved_rel
        if _torrent_has_payload_files(cand):
            dl_dir = cand
            ctx["torbox"] = bool(state.get("used_torbox"))

    if dl_dir is None:
        target = (state.get("resolved_target") or d.get("audio_url") or "").strip()
        if not target:
            rec = _find_any_record(d.get("source", ""), d["source_id"])
            target = (rec.get("audio_url") or "").strip() if rec else ""
        if not target:
            raise RuntimeError("No magnet link or torrent URL for %s" % d["title"])

        source = d.get("source", "")
        if source in _INDEXER_DETAIL_SOURCES and not target.startswith("magnet:"):
            target = _indexer_details_magnet(target)
        _update_dl_state(tmp_dir, resolved_target=target)

        if d.get("progress_pct") is None:
            update_download(d["id"], detail="Fetching torrent metadata…", progress_pct=0)
        else:
            update_download(d["id"], detail="Resuming torrent download…")
        aria_input = _resolve_torrent_magnet_or_file(target, tmp_dir)

        dl_dir = _torrent_fetch_stage(d, aria_input, aria_dir, torbox_dir, ctx)
        _update_dl_state(
            tmp_dir,
            transfer_complete=True,
            payload_dir=dl_dir.name,
            used_torbox=bool(ctx.get("torbox")),
        )

    _check_cancelled(d["id"])

    # Loose audio and archived books can coexist in a collection. Group each
    # source tree independently so extraction scratch directories never become titles.
    audio_files = sorted(
        [p for p in dl_dir.rglob("*") if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS],
        key=_natural_sort_key,
    )
    groups = _torrent_book_groups(audio_files, dl_dir, fallback_title=d.get("title") or "")
    archives = sorted(
        [p for p in dl_dir.rglob("*") if p.is_file() and p.suffix.lower() in _IRC_ARCHIVE_EXTS],
        key=_natural_sort_key,
    )
    if archives:
        extracted_root = _prepare_clean_dir(tmp_dir / "extracted")
        for idx, arc in enumerate(archives):
            _check_cancelled(d["id"])
            extract_dir = extracted_root / f"archive-{idx:04d}"
            extract_dir.mkdir()
            if zipfile.is_zipfile(arc):  # also supports audiobook ZIPs renamed .zab
                with zipfile.ZipFile(arc) as zf:
                    base = extract_dir.resolve()
                    for member in zf.infolist():
                        candidate = (base / member.filename).resolve()
                        if base != candidate and base not in candidate.parents:
                            raise RuntimeError("Archive contains an unsafe file path")
                        if (member.external_attr >> 16) & 0o170000 == 0o120000:
                            raise RuntimeError("Archive contains a symbolic link")
                    zf.extractall(extract_dir)
            elif shutil.which("unar"):
                r = subprocess.run(["unar", "-q", "-o", str(extract_dir), str(arc)], capture_output=True, text=True, timeout=600)
                if r.returncode != 0:
                    raise RuntimeError("Archive extraction failed: %s" % (r.stderr.strip() or "unar error")[:200])
            else:
                raise RuntimeError("Archive extraction requires unar; retained files have not been discarded")
            extracted = sorted(
                [p for p in extract_dir.rglob("*") if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS],
                key=_natural_sort_key,
            )
            audio_files.extend(extracted)
            groups.extend(_torrent_book_groups(extracted, extract_dir, fallback_title=arc.stem))
    if not audio_files:
        raise RuntimeError("Torrent finished but contained no supported audio files")

    conv_dir = _prepare_clean_dir(tmp_dir / "conv")

    # Prepare ALL books & conversions first; only place once every book is ready.
    if len(groups) > 1:
        all_placements = []
        first_path = None
        first_fmt = "mp3"
        for group_title, group_files in groups:
            _check_cancelled(d["id"])
            placements, path, fmt_, _detail = _prepare_collection_book(
                d, d.get("author") or "Unknown Author", group_title, group_files, conv_dir, fmt
            )
            all_placements.extend(placements)
            if first_path is None:
                first_path = path
                first_fmt = fmt_
        total_size = 0
        for src_p, dest in all_placements:
            _check_cancelled(d["id"])
            _place_file_atomic(src_p, dest)
            total_size += Path(dest).stat().st_size
        _complete_download(d["id"], path=first_path,
                           size_bytes=total_size,
                           detail=f"Done ({len(groups)} books · {sum(len(f) for _, f in groups)} files)",
                           progress_pct=100, format=first_fmt)
        _cleanup_workspace(d["id"])
        return

    # Placement / conversion using Reverb's smart rules:
    # 1. Multiple audio files -> already chaptered; place non-destructively into <Author>/<Title>/
    if len(audio_files) > 1:
        _verify_audio(audio_files[0])
        book_dir = book_output_path(d["author"], d["title"], "mp3").parent
        placements = []
        used_names = set()
        first_out = None
        for idx, af in enumerate(audio_files, 1):
            dest_name = sanitize_filename(af.name)
            if dest_name.lower() in used_names:
                dest_name = f"{idx:03d} - {dest_name}"
            used_names.add(dest_name.lower())
            dest = book_dir / dest_name
            placements.append((af, dest))
            if first_out is None:
                first_out = dest
        total_bytes = 0
        for src_p, dest in placements:
            _check_cancelled(d["id"])
            _place_file_atomic(src_p, dest)
            total_bytes += Path(dest).stat().st_size
        first_fmt = first_out.suffix.lstrip(".").lower() if first_out else "mp3"
        _complete_download(d["id"], path=str(first_out),
                           size_bytes=total_bytes, detail=f"Done ({len(audio_files)} files)",
                           progress_pct=100, format=first_fmt)
        _cleanup_workspace(d["id"])
        return

    # 2. Single audio file
    single = audio_files[0]
    sext = single.suffix.lower()
    _verify_audio(single)
    if sext in (".m4b", ".m4a"):
        out_path = book_output_path(d["author"], d["title"], "m4b")
        _place_file_atomic(single, out_path)
        lib_size = Path(out_path).stat().st_size
        _complete_download(d["id"], path=str(out_path),
                           size_bytes=lib_size, detail="Done", progress_pct=100, format="m4b")
        _cleanup_workspace(d["id"])
        return

    if sext == ".mp3":
        total = _probe_duration(single)
        embedded = _embedded_chapter_boundaries(single)
        has_chapters = bool(embedded and (not total or embedded[-1] <= total * 1.15))
        if fmt == "m4b" and not has_chapters:
            tmp_m4b = conv_dir / "out.m4b"
            update_download(d["id"], status="converting", detail="Detecting chapters", progress_pct=0)
            chapters = _detect_chapters(single, total_sec=total)
            base_label = f"Converting to M4B ({len(chapters) + 1} chapters)" if chapters else "Converting to M4B"
            def _on_tor_prog(pct, cur_sec, speed_str, eta):
                parts = [base_label]
                if pct is not None: parts.append(f"{pct}%")
                if speed_str: parts.append(speed_str)
                if eta is not None: parts.append(_fmt_eta(eta))
                update_download(d["id"], status="converting", detail=" · ".join(parts), progress_pct=pct)
            _convert_to_m4b(single, d["title"], d["author"], d.get("narrator", ""),
                            d.get("cover_url", ""), tmp_m4b, chapters=chapters, on_progress=_on_tor_prog, work_dir=conv_dir)
            _verify_audio(tmp_m4b)
            out_path = book_output_path(d["author"], d["title"], "m4b")
            _place_file_atomic(tmp_m4b, out_path)
            lib_size = Path(out_path).stat().st_size
            done_detail = f"Done ({len(chapters) + 1} chapters)" if chapters else "Done"
            _complete_download(d["id"], path=str(out_path),
                               size_bytes=lib_size, detail=done_detail, progress_pct=100, format="m4b")
            _cleanup_workspace(d["id"])
            return
        out_path = book_output_path(d["author"], d["title"], "mp3")
        _place_file_atomic(single, out_path)
        lib_size = Path(out_path).stat().st_size
        done_detail = f"Done ({len(embedded) + 1} chapters)" if has_chapters else "Done"
        _complete_download(d["id"], path=str(out_path),
                           size_bytes=lib_size, detail=done_detail, progress_pct=100, format="mp3")
        _cleanup_workspace(d["id"])
        return

    # 3. Other single audio file (.flac, .ogg, .opus, etc.)
    out_ext = sext.lstrip(".") or "mp3"
    out_path = book_output_path(d["author"], d["title"], out_ext)
    _place_file_atomic(single, out_path)
    lib_size = Path(out_path).stat().st_size
    _complete_download(d["id"], path=str(out_path),
                       size_bytes=lib_size, detail="Done", progress_pct=100, format=out_ext)
    _cleanup_workspace(d["id"])


# ---------------------------------------------------------------------------
# Download engine
# ---------------------------------------------------------------------------

engine_state = {"busy": False, "current": None, "last_error": ""}
engine_lock = threading.Lock()


def enqueue_download(id, detail=None, allow_cancelled=False):
    with _dl_lock:
        if id in _dl_active:
            return False
        d = get_download(id)
        if not d or d.get("status") == "done":
            return False
        if d.get("status") == "cancelled" and not allow_cancelled:
            return False
        ctrl = _DownloadControl(id)
        _dl_active[id] = ctrl
        det = detail or ("Queued (resuming)" if _has_resume_state(id) else "Queued")
        update_download(id, status="queued", error="", error_code="", error_hint="",
                        error_diagnostic="", error_retryable=1, detail=det)
        t = threading.Thread(target=process_download, args=(id, ctrl), daemon=True)
        t.start()
        return True


def resume_pending_downloads():
    """Automatically enqueue rows that were queued/downloading/converting before restart.

    Historically failed and cancelled rows are intentionally skipped until the user clicks Retry.
    """
    placeholders = ", ".join("?" for _ in ACTIVE_DOWNLOAD_STATUSES)
    with db_connect() as db:
        rows = db.execute(
            f"SELECT id, status FROM downloads WHERE status IN ({placeholders}) "
            "ORDER BY created_at ASC",
            tuple(sorted(ACTIVE_DOWNLOAD_STATUSES)),
        ).fetchall()
    resumed = []
    for rid, _st in rows:
        if enqueue_download(rid, detail="Resuming after restart"):
            resumed.append(rid)
    return resumed


def process_download(id, _ctrl=None):
    if _ctrl is None:
        with _dl_lock:
            if id in _dl_active:
                return
            d_chk = get_download(id)
            if not d_chk or d_chk.get("status") in ("done", "cancelled"):
                return
            _ctrl = _DownloadControl(id)
            _dl_active[id] = _ctrl
    _dl_tls.ctrl = _ctrl
    try:
        _check_cancelled(id)
        d = get_download(id)
        if not d or d.get("status") == "cancelled":
            return
        start_detail = "Resuming" if _has_resume_state(id) else "Starting"
        update_download(id, status="downloading", error="", detail=start_detail)
        if d["source"] == "fullaudiobooks":
            _download_fullaudiobooks(d)
        elif d["source"] == "audioblive":
            _download_audioblive(d)
        elif d["source"] == "goldenaudiobooks":
            _download_goldenaudiobooks(d)
        elif d["source"] == "librivox":
            _download_librivox(d)
        elif d["source"] == "irc":
            _download_irc(d)
        elif d["source"] == "magnet":
            _download_torrent(d)
        elif d["source"] == "audiobookbay":
            _download_audiobookbay(d)
        elif d["source"] == "piratebay":
            _download_torrent(d)
        elif d["source"] in ("knaben", "limetorrents"):
            _download_indexer(d)
        else:
            raise RuntimeError("Unknown source: %s" % d["source"])
        _check_cancelled(id)
        cur = get_download(id)
        if not cur or cur.get("status") == "cancelled":
            return
        if cur.get("status") != "done":
            _complete_download(id, detail="Done", progress_pct=100)
            cur = get_download(id)
        if cur and cur.get("status") == "done":
            _cleanup_workspace(id)
        if cur and cur.get("status") == "done" and cur.get("path") and cur.get("format") in ("m4b", "mp3", "m4a"):
            threading.Thread(
                target=_abs_scan_and_match,
                args=(cur["path"], cur.get("title", ""), cur.get("author", ""), id),
                daemon=True,
            ).start()
    except _DownloadCancelled:
        pass
    except Exception as e:
        if not _ctrl.deleted and not _ctrl.cancelled and not _ctrl.cancel_event.is_set() and get_download(id) is not None:
            update_download(id, **_download_failure_fields(e, get_download(id) or {}))
    finally:
        _ctrl.force_kill_procs()
        _dl_tls.ctrl = None
        if _ctrl.deleted or get_download(id) is None:
            _cleanup_placed_files(_ctrl.delete_record or _ctrl.cancel_record)
            _cleanup_workspace(id)
        elif _ctrl.cancelled:
            _cleanup_placed_files(_ctrl.cancel_record)
            _cleanup_workspace(id)
            _clear_cancelled_manifest(id)
        with _dl_lock:
            if _dl_active.get(id) is _ctrl:
                del _dl_active[id]
        _ctrl.done_event.set()


def _http_open_request(url, headers, method="GET", timeout=TIMEOUT, allow_insecure=True):
    req = urllib.request.Request(url, headers=headers, method=method)
    try:
        return urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.URLError as e:
        if not allow_insecure or ("certificate has expired" not in str(e) and "CERTIFICATE_VERIFY_FAILED" not in str(e)):
            raise
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return urllib.request.urlopen(req, timeout=timeout, context=ctx)


def _parse_content_range(header):
    """Parse HTTP Content-Range header.

    Returns:
      ('range', start, end, total_or_none) for 'bytes start-end/total'
      ('unsatisfied', None, None, total)   for 'bytes */total'
      (None, None, None, None)             otherwise
    """
    val = (header or "").strip()
    m = re.match(r"^bytes\s+(\d+)-(\d+)/(\d+|\*)$", val, re.I)
    if m:
        start = int(m.group(1))
        end = int(m.group(2))
        total = None if m.group(3) == "*" else int(m.group(3))
        return "range", start, end, total
    m2 = re.match(r"^bytes\s+\*/(\d+)$", val, re.I)
    if m2:
        return "unsatisfied", None, None, int(m2.group(1))
    return None, None, None, None


def _http_file_is_verified_complete(dest, resource_key=None, url=None, expected_size=None):
    """Return True only when dest has a verified completion checkpoint matching identity and size."""
    dest_p = Path(dest)
    meta_path = dest_p.with_name(dest_p.name + ".meta.json")
    meta = _read_json(meta_path)
    if meta.get("completed") is not True:
        return False
    res_key = resource_key or (("url:" + _url_hash(url)) if url else None)
    if res_key and meta.get("resource_key") != res_key:
        return False
    rec_size = meta.get("size")
    if not isinstance(rec_size, int) or rec_size < 0 or not dest_p.exists():
        return False
    try:
        actual = dest_p.stat().st_size
    except OSError:
        return False
    if actual != rec_size:
        return False
    if expected_size and actual != int(expected_size):
        return False
    return True


def _verify_http_416_complete(url, part_path, offset, meta, expected_size, cr_header,
                              resp_etag, resp_lm, timeout=TIMEOUT, allow_insecure=True):
    """Verify whether an HTTP 416 genuinely means part_path already holds the entire unchanged resource."""
    if offset <= 0 or not part_path.exists():
        return False
    try:
        if part_path.stat().st_size != offset:
            return False
    except OSError:
        return False

    kind, _s, _e, cr_total = _parse_content_range(cr_header)
    if kind == "range":
        return False
    if kind == "unsatisfied" and cr_total != offset:
        return False
    if expected_size and offset != int(expected_size):
        return False
    saved_total = meta.get("total_size")
    if saved_total is not None and offset != int(saved_total):
        return False

    saved_etag = (meta.get("etag") or "").strip()
    saved_lm = (meta.get("last_modified") or "").strip()
    if saved_etag and saved_etag.startswith("W/") and not saved_lm:
        return False
    if saved_etag and resp_etag and resp_etag != saved_etag:
        return False
    if saved_lm and resp_lm and resp_lm != saved_lm:
        return False

    # Fast path: 416 itself confirmed exact total length AND matching strong validator
    if kind == "unsatisfied" and cr_total == offset and (saved_total == offset or (expected_size and int(expected_size) == offset)):
        if saved_etag and not saved_etag.startswith("W/") and resp_etag == saved_etag:
            return True
        if not saved_etag and saved_lm and resp_lm == saved_lm:
            return True

    # Active verification via HEAD (or 1-byte Range probe if HEAD is disallowed)
    try:
        with _http_open_request(url, {**HTTP_HEADERS}, method="HEAD", timeout=timeout, allow_insecure=allow_insecure) as hr:
            if getattr(hr, "status", 200) != 200:
                return False
            cl_raw = (hr.headers.get("Content-Length") or "").strip()
            if not cl_raw.isdigit() or int(cl_raw) != offset:
                return False
            if kind == "unsatisfied" and cr_total is not None and int(cl_raw) != cr_total:
                return False
            h_etag = (hr.headers.get("ETag") or "").strip()
            h_lm = (hr.headers.get("Last-Modified") or "").strip()
            if saved_etag:
                return (not saved_etag.startswith("W/")) and (h_etag == saved_etag)
            if saved_lm:
                return h_lm == saved_lm
            return bool(saved_total == offset or (expected_size and int(expected_size) == offset))
    except urllib.error.HTTPError as e:
        if e.code not in (405, 501):
            return False
    except Exception:
        return False

    # Fallback when HEAD is not allowed: verify last byte + Content-Range + validators
    probe_hdrs = {**HTTP_HEADERS, "Range": f"bytes={offset - 1}-{offset - 1}"}
    if saved_etag and not saved_etag.startswith("W/"):
        probe_hdrs["If-Range"] = saved_etag
    elif saved_lm:
        probe_hdrs["If-Range"] = saved_lm
    try:
        with _http_open_request(url, probe_hdrs, method="GET", timeout=timeout, allow_insecure=allow_insecure) as pr:
            if getattr(pr, "status", 200) != 206:
                return False
            pk, ps, pe, pt = _parse_content_range(pr.headers.get("Content-Range", ""))
            if pk != "range" or ps != offset - 1 or pe != offset - 1 or pt != offset:
                return False
            p_etag = (pr.headers.get("ETag") or "").strip()
            p_lm = (pr.headers.get("Last-Modified") or "").strip()
            if saved_etag and p_etag != saved_etag:
                return False
            if not saved_etag and saved_lm and p_lm != saved_lm:
                return False
            last_byte = pr.read(2)
            if len(last_byte) != 1:
                return False
            with open(part_path, "rb") as pf:
                pf.seek(offset - 1)
                return pf.read(1) == last_byte
    except Exception:
        return False


def _http_download_resumable(url, dest, dl_id=None, label="", resource_key=None,
                             expected_size=None, on_progress=None, timeout=TIMEOUT,
                             allow_insecure=True):
    """Download an HTTP(S) resource safely with verified Range resume and checkpoints.

    - Uses a sibling .part file and .meta.json sidecar; promotes to dest only when complete.
    - Sends Range + If-Range when resuming from a validated partial.
    - Validates 206 Content-Range offsets, lengths, Content-Length, and validators.
    - Detects truncated bodies without committing corrupt data while retaining valid bytes.
    - Safely replaces (never appends) when server ignores Range with 200 or validator changes.
    - Treats 416 as complete only when genuinely verified against size and validators.
    - Never logs raw URLs or secrets.
    """
    dest_p = Path(dest)
    dest_p.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_p.with_name(dest_p.name + ".part")
    meta_path = dest_p.with_name(dest_p.name + ".meta.json")
    res_key = resource_key or ("url:" + _url_hash(url))
    exp_size = int(expected_size) if expected_size else None

    if _http_file_is_verified_complete(dest_p, resource_key=res_key, expected_size=exp_size):
        done_sz = dest_p.stat().st_size
        if on_progress:
            on_progress(done_sz, done_sz)
        return dest_p

    meta = _read_json(meta_path)
    offset = 0
    if part_path.exists():
        try:
            psize = part_path.stat().st_size
        except OSError:
            psize = 0
        saved_etag = (meta.get("etag") or "").strip()
        saved_lm = (meta.get("last_modified") or "").strip()
        saved_total = meta.get("total_size")
        weak_only = bool(saved_etag.startswith("W/") and not saved_lm)
        # Size alone cannot establish identity: a changed resource can have the
        # same byte count. Without an If-Range validator, restart this file safely.
        has_anchor = bool((saved_etag and not saved_etag.startswith("W/")) or saved_lm)
        valid_partial = (
            psize > 0
            and meta.get("resource_key") == res_key
            and not meta.get("completed")
            and not weak_only
            and has_anchor
            and (saved_total is None or psize <= int(saved_total))
            and (exp_size is None or psize <= exp_size)
            and (exp_size is None or saved_total is None or int(saved_total) == exp_size)
        )
        if valid_partial:
            offset = psize
        else:
            try:
                part_path.unlink(missing_ok=True)
            except OSError:
                pass
            meta = {}
            offset = 0
    else:
        meta = {}

    last_emit = 0.0

    def _emit_progress(done_bytes, total_bytes, force=False):
        nonlocal last_emit
        if on_progress:
            on_progress(done_bytes, total_bytes)
            return
        if not dl_id:
            return
        now = time.monotonic()
        if not force and (now - last_emit < 1.5):
            return
        last_emit = now
        if total_bytes:
            pct = min(100, max(0, int(done_bytes / total_bytes * 100)))
            update_download(dl_id, progress_pct=pct, detail=f"{label} {pct}%".strip())
        else:
            update_download(dl_id, progress_pct=None, detail=f"{label} {done_bytes // (1024 * 1024)} MB".strip())

    restarts = 0
    max_restarts = 1
    windows = 0
    max_windows = 10000

    while True:
        _check_cancelled(dl_id)
        headers = {**HTTP_HEADERS}
        if offset > 0:
            headers["Range"] = f"bytes={offset}-"
            saved_etag = (meta.get("etag") or "").strip()
            saved_lm = (meta.get("last_modified") or "").strip()
            if saved_etag and not saved_etag.startswith("W/"):
                headers["If-Range"] = saved_etag
            elif saved_lm:
                headers["If-Range"] = saved_lm

        try:
            resp = _http_open_request(url, headers, method="GET", timeout=timeout, allow_insecure=allow_insecure)
        except urllib.error.HTTPError as e:
            if e.code == 416 and offset > 0:
                cr_hdr = e.headers.get("Content-Range", "") if e.headers else ""
                r_etag = (e.headers.get("ETag") or "").strip() if e.headers else ""
                r_lm = (e.headers.get("Last-Modified") or "").strip() if e.headers else ""
                try:
                    e.close()
                except Exception:
                    pass
                if _verify_http_416_complete(
                    url, part_path, offset, meta, exp_size, cr_hdr, r_etag, r_lm,
                    timeout=timeout, allow_insecure=allow_insecure,
                ):
                    break
                if restarts < max_restarts:
                    part_path.unlink(missing_ok=True)
                    meta = {}
                    _write_json_atomic(meta_path, meta)
                    offset = 0
                    restarts += 1
                    continue
                raise RuntimeError("Download failed (HTTP 416 Range Not Satisfiable)")
            code = e.code
            try:
                e.close()
            except Exception:
                pass
            raise RuntimeError("Download failed (HTTP %s)" % code)
        except (urllib.error.URLError, http.client.HTTPException, OSError) as e:
            _check_cancelled(dl_id)
            raise RuntimeError("Download failed: %s" % _safe_err_text(getattr(e, "reason", e)))

        _close_resp = lambda r=resp: _close_http_response(r)
        _register_closer(_close_resp)
        try:
            with resp as r:
                _check_cancelled(dl_id)
                status = getattr(r, "status", 200)
                resp_etag = (r.headers.get("ETag") or "").strip()
                resp_lm = (r.headers.get("Last-Modified") or "").strip()
                cl_raw = (r.headers.get("Content-Length") or "").strip()
                content_length = int(cl_raw) if cl_raw.isdigit() else None

                if status == 206:
                    kind, cr_start, cr_end, cr_total = _parse_content_range(r.headers.get("Content-Range", ""))
                    if kind != "range" or cr_end < cr_start or (cr_total is not None and cr_end >= cr_total):
                        raise RuntimeError("Invalid HTTP 206 Content-Range header")
                    expected_body = cr_end - cr_start + 1
                    if content_length is not None and content_length != expected_body:
                        raise RuntimeError(
                            "Invalid HTTP 206 Content-Length (%d != %d)" % (content_length, expected_body)
                        )
                    if cr_start != offset:
                        raise RuntimeError(
                            "Invalid HTTP 206 Content-Range offset (expected %d, got %d)" % (offset, cr_start)
                        )
                    if offset > 0:
                        saved_etag = (meta.get("etag") or "").strip()
                        saved_lm = (meta.get("last_modified") or "").strip()
                        saved_total = meta.get("total_size")
                        changed = False
                        if saved_etag and resp_etag and resp_etag != saved_etag:
                            changed = True
                        if saved_lm and resp_lm and resp_lm != saved_lm:
                            changed = True
                        if saved_total is not None and cr_total is not None and cr_total != int(saved_total):
                            changed = True
                        if exp_size is not None and cr_total is not None and cr_total != exp_size:
                            changed = True
                        if changed:
                            if restarts < max_restarts:
                                part_path.unlink(missing_ok=True)
                                meta = {}
                                _write_json_atomic(meta_path, meta)
                                offset = 0
                                restarts += 1
                                continue
                            raise RuntimeError("Remote resource changed during resume")
                    elif exp_size is not None and cr_total is not None and cr_total != exp_size:
                        raise RuntimeError("Unexpected file size (expected %d, got %d)" % (exp_size, cr_total))

                    total_known = cr_total if cr_total is not None else (meta.get("total_size") or exp_size)
                    meta = {
                        "resource_key": res_key,
                        "etag": resp_etag or meta.get("etag", ""),
                        "last_modified": resp_lm or meta.get("last_modified", ""),
                        "total_size": total_known,
                        "completed": False,
                        "size": offset,
                    }
                    _write_json_atomic(meta_path, meta)

                    mode = "ab" if offset > 0 else "wb"
                    bytes_read = 0
                    try:
                        with open(part_path, mode) as f:
                            while True:
                                _check_cancelled(dl_id)
                                chunk = r.read(1024 * 64)
                                _check_cancelled(dl_id)
                                if not chunk:
                                    break
                                f.write(chunk)
                                bytes_read += len(chunk)
                                _emit_progress(offset + bytes_read, total_known)
                    except _DownloadCancelled:
                        raise
                    except (http.client.HTTPException, OSError, ValueError) as e:
                        _check_cancelled(dl_id)
                        raise RuntimeError("Download interrupted: %s" % _safe_err_text(e))

                    if bytes_read != expected_body:
                        raise RuntimeError("Truncated HTTP 206 response (%d/%d bytes)" % (bytes_read, expected_body))
                    offset += bytes_read
                    final_total = cr_total if cr_total is not None else exp_size
                    if final_total is not None:
                        if offset < final_total:
                            windows += 1
                            if windows > max_windows or bytes_read == 0:
                                raise RuntimeError("HTTP 206 transfer stalled")
                            continue
                        if offset > final_total:
                            raise RuntimeError("HTTP transfer exceeded expected size (%d/%d)" % (offset, final_total))
                    break

                elif status == 200:
                    if exp_size is not None and content_length is not None and content_length != exp_size:
                        raise RuntimeError("Unexpected file size (expected %d, got %d)" % (exp_size, content_length))
                    # Safe replace: never append to stale partial bytes on a 200 response.
                    offset = 0
                    total_known = content_length if content_length is not None else exp_size
                    meta = {
                        "resource_key": res_key,
                        "etag": resp_etag,
                        "last_modified": resp_lm,
                        "total_size": total_known,
                        "completed": False,
                        "size": 0,
                    }
                    _write_json_atomic(meta_path, meta)

                    bytes_read = 0
                    try:
                        with open(part_path, "wb") as f:
                            while True:
                                _check_cancelled(dl_id)
                                chunk = r.read(1024 * 64)
                                _check_cancelled(dl_id)
                                if not chunk:
                                    break
                                f.write(chunk)
                                bytes_read += len(chunk)
                                _emit_progress(bytes_read, total_known)
                    except _DownloadCancelled:
                        raise
                    except (http.client.HTTPException, OSError, ValueError) as e:
                        _check_cancelled(dl_id)
                        raise RuntimeError("Download interrupted: %s" % _safe_err_text(e))

                    if content_length is not None and bytes_read != content_length:
                        raise RuntimeError("Truncated HTTP response (%d/%d bytes)" % (bytes_read, content_length))
                    if exp_size is not None and bytes_read != exp_size:
                        raise RuntimeError("Incomplete HTTP response (%d/%d bytes)" % (bytes_read, exp_size))
                    offset = bytes_read
                    break

                else:
                    raise RuntimeError("Download failed (HTTP %s)" % status)
        finally:
            _unregister_closer(_close_resp)

    _check_cancelled(dl_id)
    os.replace(str(part_path), str(dest_p))
    meta["completed"] = True
    meta["size"] = offset
    meta["total_size"] = offset
    _write_json_atomic(meta_path, meta)
    _emit_progress(offset, offset, force=True)
    return dest_p


def _stream_to_file(url, dest, id, label="", resource_key=None, expected_size=None, on_progress=None):
    return _http_download_resumable(
        url,
        dest,
        dl_id=id,
        label=label,
        resource_key=resource_key,
        expected_size=expected_size,
        on_progress=on_progress,
    )


def _verify_audio(path):
    """ffprobe sanity check; raises on failure."""
    r = subprocess.run(
        ["ffprobe", "-v", "error", "-show_format", "-show_streams", str(path)],
        capture_output=True, text=True, timeout=60,
    )
    if r.returncode != 0 or "codec_name" not in r.stdout:
        raise RuntimeError("ffprobe failed: %s" % (r.stderr.strip() or "bad audio"))
    return True


def _probe_duration(path):
    """Return duration in seconds (or None) via ffprobe."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-show_format", str(path)],
            capture_output=True, text=True, timeout=60,
        )
        m = re.search(r"duration=([0-9.]+)", r.stdout)
        return float(m.group(1)) if m else None
    except Exception:
        return None


def _probe_audio_info(path):
    """Return basic audio stream metadata (codec_name, bit_rate, channels, sample_rate)."""
    info = {}
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "a:0",
             "-show_entries", "stream=codec_name,bit_rate,channels,sample_rate",
             "-of", "default=nw=1", str(path)],
            capture_output=True, text=True, timeout=60,
        )
        for line in (r.stdout or "").splitlines():
            if "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip()
            if not v or v == "N/A":
                continue
            if k in ("bit_rate", "channels", "sample_rate"):
                try:
                    info[k] = int(v)
                except ValueError:
                    pass
            else:
                info[k] = v
    except Exception:
        pass
    return info


def _fmt_eta(sec):
    if sec is None or sec < 0:
        return ""
    sec = int(sec)
    if sec < 60:
        return f"~{sec}s left"
    m, s = divmod(sec, 60)
    if m < 60:
        return f"~{m}m {s:02d}s left"
    h, m = divmod(m, 60)
    return f"~{h}h {m:02d}m left"


def _run_ffmpeg_with_progress(cmd, total_sec=None, on_progress=None, timeout=1800):
    """Run an ffmpeg command with `-progress pipe:1 -nostats` and stream live progress."""
    _check_cancelled()
    full_cmd = [cmd[0], "-progress", "pipe:1", "-nostats"] + list(cmd[1:])
    proc = subprocess.Popen(
        full_cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    _register_proc(proc)
    stderr_chunks = []

    def _drain_stderr():
        try:
            for line in proc.stderr:
                stderr_chunks.append(line)
        except Exception:
            pass

    t_err = threading.Thread(target=_drain_stderr, daemon=True)
    t_err.start()

    cur_sec = 0.0
    speed_str = ""
    speed_val = 0.0
    last_emit = 0.0
    start_ts = time.monotonic()

    try:
        for raw in proc.stdout:
            _check_cancelled()
            if time.monotonic() - start_ts > timeout:
                proc.kill()
                raise subprocess.TimeoutExpired(full_cmd, timeout)
            line = raw.strip()
            if "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip()
            if k in ("out_time_us", "out_time_ms") and v not in ("N/A", ""):
                try:
                    us = int(v)
                    if us >= 0:
                        cur_sec = us / 1_000_000.0
                except ValueError:
                    pass
            elif k == "speed" and v not in ("N/A", ""):
                speed_str = v
                m = re.match(r"([0-9.]+)x", v)
                if m:
                    try:
                        speed_val = float(m.group(1))
                    except ValueError:
                        speed_val = 0.0
            elif k == "progress" and on_progress:
                now = time.monotonic()
                if v == "end" or (now - last_emit >= 1.5):
                    last_emit = now
                    pct = None
                    eta = None
                    if total_sec and total_sec > 0:
                        pct = min(99, max(0, int(cur_sec / total_sec * 100)))
                        if speed_val > 0 and cur_sec < total_sec:
                            eta = (total_sec - cur_sec) / speed_val
                    try:
                        on_progress(pct, cur_sec, speed_str, eta)
                    except Exception:
                        pass
        proc.wait(timeout=max(1, int(timeout - (time.monotonic() - start_ts))))
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        _unregister_proc(proc)
        try:
            proc.stdout.close()
        except Exception:
            pass
        t_err.join(timeout=5)
        try:
            proc.stderr.close()
        except Exception:
            pass

    _check_cancelled()
    return proc.returncode, "".join(stderr_chunks)


def _filter_silence_boundaries(silence_pairs, min_gap=4.0, min_chapter_sec=60.0, total_sec=None):
    """Turn raw (silence_end, silence_duration) pairs into cleaned chapter boundaries."""
    starts = [end for end, dur in silence_pairs if dur >= min_gap]
    # merge clumps (pauses within ~4s of each other) — keep the later end
    bounds = []
    for t in starts:
        if bounds and t - bounds[-1] < 4.0:
            bounds[-1] = t
        else:
            bounds.append(t)
    # keep only boundaries that make a chapter >= min_chapter_sec; drop intro silences
    final = []
    for b in bounds:
        if not final:
            if b >= min_chapter_sec:
                final.append(b)
            continue
        if b - final[-1] < min_chapter_sec:
            final[-1] = b
        else:
            final.append(b)
    if total_sec:
        final = [t for t in final if 0.5 < t < total_sec - 30.0]
    return final


def _detect_silence_boundaries(path, noise_db="-40dB", min_gap=4.0, min_chapter_sec=60.0,
                               total_sec=None, on_progress=None):
    """Detect chapter-break pauses (long silences) as boundary timestamps (seconds)."""
    cmd = ["ffmpeg", "-hide_banner", "-y", "-i", str(path),
           "-af", "silencedetect=noise=%s:d=%s" % (noise_db, min_gap),
           "-f", "null", "-"]
    _, stderr = _run_ffmpeg_with_progress(cmd, total_sec=total_sec, on_progress=on_progress, timeout=900)
    pairs = [
        (float(end), float(dur))
        for end, dur in re.findall(r"silence_end:\s*([0-9.]+)\s*\|\s*silence_duration:\s*([0-9.]+)", stderr)
    ]
    return _filter_silence_boundaries(pairs, min_gap=min_gap, min_chapter_sec=min_chapter_sec, total_sec=total_sec)


def _embedded_chapter_boundaries(path):
    """Boundary times from the source audio's own embedded chapters (excluding the first 0s start)."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-show_chapters", str(path)],
            capture_output=True, text=True, timeout=60,
        )
        starts = [float(m.group(1)) for m in re.finditer(r"start_time=([0-9.]+)", r.stdout or "")]
        return [t for t in starts if t > 0.5]
    except Exception:
        return []


def _detect_chapters(path, total_sec=None, on_progress=None):
    """Best-effort chapter boundaries from audio gaps in a single ffmpeg pass.

    Scans once at >=2s silence, then prefers coarse pauses (>=4s) if >=3 are found,
    falling back to finer gaps (>=2s) without re-decoding the file.
    """
    try:
        cmd = ["ffmpeg", "-hide_banner", "-y", "-i", str(path),
               "-af", "silencedetect=noise=-40dB:d=2.0",
               "-f", "null", "-"]
        _, stderr = _run_ffmpeg_with_progress(cmd, total_sec=total_sec, on_progress=on_progress, timeout=900)
        pairs = [
            (float(end), float(dur))
            for end, dur in re.findall(r"silence_end:\s*([0-9.]+)\s*\|\s*silence_duration:\s*([0-9.]+)", stderr)
        ]
    except _DownloadCancelled:
        raise
    except Exception:
        return []
    coarse = _filter_silence_boundaries(pairs, min_gap=4.0, min_chapter_sec=60.0, total_sec=total_sec)
    if len(coarse) >= 3:
        return coarse
    return _filter_silence_boundaries(pairs, min_gap=2.0, min_chapter_sec=60.0, total_sec=total_sec)


def _chapter_boundaries_for_files(chapter_paths):
    """Real chapter boundaries from merged chapter files (cumulative durations)."""
    bounds = []
    total = 0.0
    for i, path in enumerate(chapter_paths):
        d = _probe_duration(path) or 0.0
        total += d
        if i < len(chapter_paths) - 1:
            bounds.append(total)
    return bounds


def _write_chapters_ffmetadata(boundaries, total_sec, out_path):
    clean = sorted({float(b) for b in boundaries if 0.5 < float(b) < float(total_sec) - 0.5})
    marks = [0.0] + clean + [float(total_sec)]
    with open(out_path, "w") as f:
        f.write(";FFMETADATA1\n\n")
        for i in range(len(marks) - 1):
            start_ms = int(marks[i] * 1000)
            end_ms = int(marks[i + 1] * 1000)
            if end_ms <= start_ms:
                continue
            f.write("[CHAPTER]\nTIMEBASE=1/1000\nSTART=%d\nEND=%d\ntitle=Chapter %d\n\n" % (
                start_ms, end_ms, i + 1))
    return out_path


def _build_m4b_mux_cmd(audio_input_args, audio_codec_args, title, author, narrator,
                       cover_tmp, chapters_tmp, out_path):
    """Assemble the final ffmpeg M4B mux command (audio + optional cover + chapters + tags)."""
    cmd = ["ffmpeg", "-y"] + list(audio_input_args)
    if cover_tmp:
        cmd += ["-i", str(cover_tmp)]
    if chapters_tmp:
        cmd += ["-f", "ffmetadata", "-i", str(chapters_tmp)]

    cmd += ["-map", "0:a"] + list(audio_codec_args)
    if cover_tmp:
        cmd += ["-map", "1:v", "-c:v", "mjpeg",
                "-disposition:v", "attached_pic", "-b:v", "300k"]
    if chapters_tmp:
        ch_idx = 2 if cover_tmp else 1
        cmd += ["-map_chapters", str(ch_idx)]
    cmd += [
        "-metadata", "title=%s" % title,
        "-metadata", "artist=%s" % author,
        "-metadata", "album=%s" % title,
        "-metadata", "album_artist=%s" % author,
    ]
    if narrator:
        cmd += ["-metadata", "narrator=%s" % narrator]
    cmd += ["-movflags", "+faststart", str(out_path)]
    return cmd


def _encode_chunks_parallel(src_audio, total_sec, target_kbps, chunk_dir, on_progress=None):
    """Split src_audio via lossless stream copy and encode AAC chunks in parallel across CPU cores.

    Returns list of encoded .m4a chunk paths in order, or None if splitting is not beneficial.
    """
    num_chunks = min(_ENCODE_WORKERS, max(2, int(total_sec // 300)))
    seg_time = max(120, int(total_sec / num_chunks) + 1)
    src_ext = Path(src_audio).suffix.lower() or ".mp3"
    seg_pattern = str(chunk_dir / f"seg_%03d{src_ext}")

    _check_cancelled()
    split = subprocess.run(
        ["ffmpeg", "-hide_banner", "-v", "error", "-y", "-i", str(src_audio),
         "-vn", "-f", "segment", "-segment_time", str(seg_time),
         "-c", "copy", "-reset_timestamps", "1", seg_pattern],
        capture_output=True, text=True, timeout=600,
    )
    _check_cancelled()
    seg_files = sorted(chunk_dir.glob(f"seg_*{src_ext}"))
    if split.returncode != 0 or len(seg_files) < 2:
        return None

    m4a_files = [chunk_dir / f"seg_{i:03d}.m4a" for i in range(len(seg_files))]
    chunk_secs = [0.0] * len(seg_files)
    prog_lock = threading.Lock()
    start_ts = time.monotonic()
    last_emit = [0.0]

    def _emit_aggregate(force=False):
        if not on_progress:
            return
        now = time.monotonic()
        with prog_lock:
            if not force and (now - last_emit[0]) < 1.5:
                return
            last_emit[0] = now
            done_sec = sum(chunk_secs)
        elapsed = max(0.1, now - start_ts)
        agg_speed = done_sec / elapsed
        speed_str = f"{agg_speed:.1f}x" if agg_speed >= 0.5 else ""
        pct = min(98, max(0, int(done_sec / total_sec * 100))) if total_sec else None
        eta = (total_sec - done_sec) / agg_speed if (total_sec and agg_speed > 0 and done_sec < total_sec) else None
        try:
            on_progress(pct, done_sec, speed_str, eta)
        except Exception:
            pass

    owner = _current_ctrl()

    def _encode_one_inner(idx, in_path, out_m4a):
        def _on_chunk_prog(_pct, cur_sec, _spd, _eta):
            with prog_lock:
                if cur_sec > chunk_secs[idx]:
                    chunk_secs[idx] = cur_sec
            _emit_aggregate(force=False)

        cmd = [
            "ffmpeg", "-hide_banner", "-y", "-i", str(in_path),
            "-vn", "-c:a", "aac", "-aac_coder", "fast", "-b:a", f"{target_kbps}k",
            str(out_m4a),
        ]
        with _ENCODE_SEM:
            _check_cancelled()
            rc, stderr = _run_ffmpeg_with_progress(cmd, total_sec=None, on_progress=_on_chunk_prog, timeout=3600)
        if rc != 0 or not out_m4a.exists():
            raise RuntimeError("ffmpeg chunk encode failed: %s" % (stderr.strip().splitlines() or ["unknown error"])[-1])
        # Mark chunk complete with its actual duration
        dur = _probe_duration(out_m4a)
        if dur:
            with prog_lock:
                chunk_secs[idx] = max(chunk_secs[idx], dur)
        _emit_aggregate(force=True)
        return out_m4a

    def _encode_one(idx, in_path, out_m4a):
        # Pool threads do not inherit thread-local cancellation/process ownership.
        previous = _current_ctrl()
        _dl_tls.ctrl = owner
        try:
            _check_cancelled()
            return _encode_one_inner(idx, in_path, out_m4a)
        finally:
            _dl_tls.ctrl = previous

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(seg_files)) as pool:
        futs = [pool.submit(_encode_one, i, seg_files[i], m4a_files[i]) for i in range(len(seg_files))]
        for fut in futs:
            fut.result()

    return m4a_files


def _convert_to_m4b(src_mp3, title, author, narrator, cover_url, out_path, chapters=None, on_progress=None, work_dir=None):
    """Convert audio -> m4b using ffmpeg with metadata, cover art and optional chapters.

    Uses stream copy if already AAC, or parallel multi-core AAC encoding (-aac_coder fast)
    for long MP3 inputs so conversions saturate available CPU cores cleanly.
    chapters: list of boundary timestamps (seconds); chapter 1 starts at 0.
    """
    scratch_root = Path(work_dir) if work_dir is not None else TEMP_DIR
    scratch_root.mkdir(parents=True, exist_ok=True)
    cover_tmp = None
    if cover_url:
        try:
            cover_tmp = scratch_root / f"{uuid.uuid4().hex}.jpg"
            _stream_to_tmp(cover_url, cover_tmp)
        except _DownloadCancelled:
            raise
        except Exception:
            cover_tmp = None

    total_sec = _probe_duration(src_mp3)
    audio_info = _probe_audio_info(src_mp3)
    already_aac = (audio_info.get("codec_name") == "aac")
    src_bps = audio_info.get("bit_rate")
    target_kbps = max(64, min(128, int(round(src_bps / 1000.0)))) if src_bps else 128

    chapters_tmp = None
    if chapters is not None:
        if chapters and total_sec and len(chapters) < 5000:
            chapters_tmp = scratch_root / f"{uuid.uuid4().hex}.ffmetadata"
            _write_chapters_ffmetadata(chapters, total_sec, chapters_tmp)
        else:
            # inner fall-through: force zero chapters (empty ffmetadata) so any
            # source-embedded chapters are replaced
            chapters_tmp = scratch_root / f"{uuid.uuid4().hex}.ffmetadata"
            Path(chapters_tmp).write_text(";FFMETADATA1\n")

    chunk_dir = None
    try:
        m4a_chunks = None
        if not already_aac and total_sec and total_sec >= 600 and _ENCODE_WORKERS >= 2:
            chunk_dir = scratch_root / f"chunks-{uuid.uuid4().hex}"
            chunk_dir.mkdir(parents=True, exist_ok=True)
            try:
                m4a_chunks = _encode_chunks_parallel(
                    src_mp3, total_sec, target_kbps, chunk_dir, on_progress=on_progress
                )
            except _DownloadCancelled:
                raise
            except Exception:
                # Fall back to single-pass encode if chunked split/encode fails
                m4a_chunks = None

        if m4a_chunks:
            concat_list = chunk_dir / "concat.txt"
            concat_list.write_text("\n".join(f"file '{p}'" for p in m4a_chunks))
            cmd = _build_m4b_mux_cmd(
                ["-f", "concat", "-safe", "0", "-i", str(concat_list)],
                ["-c:a", "copy"],
                title, author, narrator, cover_tmp, chapters_tmp, out_path,
            )
            rc, stderr = _run_ffmpeg_with_progress(cmd, total_sec=total_sec, on_progress=None, timeout=1800)
        elif already_aac:
            cmd = _build_m4b_mux_cmd(
                ["-i", str(src_mp3)],
                ["-c:a", "copy"],
                title, author, narrator, cover_tmp, chapters_tmp, out_path,
            )
            rc, stderr = _run_ffmpeg_with_progress(cmd, total_sec=total_sec, on_progress=on_progress, timeout=1800)
        else:
            cmd = _build_m4b_mux_cmd(
                ["-i", str(src_mp3)],
                ["-c:a", "aac", "-aac_coder", "fast", "-b:a", f"{target_kbps}k"],
                title, author, narrator, cover_tmp, chapters_tmp, out_path,
            )
            with _ENCODE_SEM:
                _check_cancelled()
                rc, stderr = _run_ffmpeg_with_progress(cmd, total_sec=total_sec, on_progress=on_progress, timeout=7200)

        if rc != 0 or not Path(out_path).exists():
            raise RuntimeError("ffmpeg m4b conversion failed: %s" % (stderr.strip().splitlines() or ["unknown error"])[-1])
        return out_path
    finally:
        if chunk_dir:
            shutil.rmtree(chunk_dir, ignore_errors=True)
        if cover_tmp:
            try:
                cover_tmp.unlink()
            except Exception:
                pass
        if chapters_tmp:
            try:
                chapters_tmp.unlink()
            except Exception:
                pass


def _stream_to_tmp(url, dest):
    _check_cancelled()
    req = urllib.request.Request(url, headers=HTTP_HEADERS)
    resp = urllib.request.urlopen(req, timeout=TIMEOUT)
    _close_resp = lambda r=resp: _close_http_response(r)
    _register_closer(_close_resp)
    try:
        with resp as r:
            with open(dest, "wb") as f:
                while True:
                    _check_cancelled()
                    chunk = r.read(64 * 1024)
                    _check_cancelled()
                    if not chunk:
                        break
                    f.write(chunk)
    except _DownloadCancelled:
        raise
    except Exception:
        _check_cancelled()
        raise
    finally:
        _unregister_closer(_close_resp)
    return dest


def book_output_path(author, title, ext):
    """Return <library>/<Author>/<Title>/<Title>.<ext>. Folders are created on placement."""
    lib = library_dir()
    author_dir = sanitize_filename(author or "Unknown Author")
    title_dir = sanitize_filename(title or "audiobook")
    book_dir = lib / author_dir / title_dir
    return book_dir / f"{title_dir}.{ext}"


# ---------------------------------------------------------------------------
# Audiobookshelf integration (auto-scan + auto-match new books)
# ---------------------------------------------------------------------------

_ABS_LOCK = threading.Lock()


def _abs_request(cfg, method, path, payload=None, timeout=30):
    url = cfg["url"].rstrip("/") + path
    headers = {
        "Authorization": f"Bearer {cfg['apiKey']}",
        "User-Agent": HTTP_HEADERS["User-Agent"],
    }
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode("utf-8", "replace")
        return json.loads(raw) if raw.strip() else {}


def _abs_resolve_library_id(cfg):
    if cfg.get("libraryId"):
        return cfg["libraryId"]
    res = _abs_request(cfg, "GET", "/api/libraries")
    libs = res.get("libraries") or []
    for lib in libs:
        if lib.get("mediaType") == "book":
            return lib.get("id", "")
    return libs[0].get("id", "") if libs else ""


def _abs_find_items_for_path(cfg, lib_id, out_path):
    """Return all Audiobookshelf library items corresponding to out_path."""
    out_p = Path(out_path)
    try:
        rel_dir = out_p.parent.relative_to(library_dir()).as_posix().lower()
    except Exception:
        rel_dir = f"{out_p.parent.parent.name}/{out_p.parent.name}".lower()
    rel_file = out_p.name.lower()

    res = _abs_request(cfg, "GET", f"/api/libraries/{lib_id}/items?sort=addedAt&desc=1&limit=40")
    matches = []
    for item in res.get("results") or []:
        rel = str(item.get("relPath") or "").replace("\\", "/").strip("/").lower()
        full = str(item.get("path") or "").replace("\\", "/").strip("/").lower()
        if rel == rel_dir or full.endswith("/" + rel_dir) or rel.endswith("/" + rel_file):
            matches.append(item)
    return matches


def _abs_find_item_for_path(cfg, lib_id, out_path):
    matches = _abs_find_items_for_path(cfg, lib_id, out_path)
    return matches[0] if matches else None


def _abs_match_item(cfg, item_id, title="", author=""):
    payload = {
        "provider": cfg.get("provider") or "audible",
        "overrideDefaults": True,
    }
    if title:
        payload["title"] = title
    if author and author.lower() != "unknown author":
        payload["author"] = author
    return _abs_request(cfg, "POST", f"/api/items/{item_id}/match", payload=payload, timeout=45)


def _abs_scan_and_match(out_path, title="", author="", dl_id=None):
    """Wait for Audiobookshelf's file watcher (falling back to a scan only after 45s) and Quick Match.

    ABS's watcher takes ~15-30s on large libraries to index a new folder. Waiting up to 45s
    before falling back to a manual scan prevents the watcher + concurrent scan race that
    creates duplicate DB records for the same folder. Also deduplicates same-relPath DB rows
    if any occur (hard=0, never deletes files). Never raises.
    """
    cfg = get_settings().get("audiobookshelf") or {}
    if not cfg.get("enabled") or not cfg.get("url") or not cfg.get("apiKey"):
        return False
    try:
        with _ABS_LOCK:
            lib_id = _abs_resolve_library_id(cfg)
            if not lib_id:
                return False
            # Give ABS's built-in file watcher plenty of time (up to 45s) to finish indexing
            items = []
            for _ in range(15):
                time.sleep(3.0)
                items = _abs_find_items_for_path(cfg, lib_id, out_path)
                if items:
                    break
            # Only trigger a manual library scan if the watcher truly didn't pick it up
            if not items:
                try:
                    _abs_request(cfg, "POST", f"/api/libraries/{lib_id}/scan")
                except Exception:
                    pass
                for _ in range(10):
                    time.sleep(3.0)
                    items = _abs_find_items_for_path(cfg, lib_id, out_path)
                    if items:
                        break
            if not items:
                return False
            # Deduplicate if ABS ever created >1 DB row for the exact same folder (hard=0 keeps files)
            item = items[0]
            for extra in items[1:]:
                try:
                    _abs_request(cfg, "DELETE", f"/api/items/{extra['id']}?hard=0")
                except Exception:
                    pass
            res = _abs_match_item(cfg, item["id"], title=title, author=author)
            owned_invalidate()
            matched = bool(res.get("updated") or res.get("warning") is None)
            if dl_id and matched:
                cur = get_download(dl_id)
                if cur and cur.get("status") == "done":
                    det = cur.get("detail") or "Done"
                    if "Matched" not in det:
                        update_download(dl_id, detail=f"{det} · Matched in ABS")
            return matched
    except Exception as e:
        logging.warning("Audiobookshelf scan/match failed for %s: %s", title or out_path, e)
        return False


def _abs_match_all_unmatched():
    """Find items in Audiobookshelf missing a description/asin and run Quick Match on them."""
    cfg = get_settings().get("audiobookshelf") or {}
    if not cfg.get("url") or not cfg.get("apiKey"):
        raise RuntimeError("Audiobookshelf URL and API token are required")
    lib_id = _abs_resolve_library_id(cfg)
    if not lib_id:
        raise RuntimeError("No Audiobookshelf book library found")
    res = _abs_request(cfg, "GET", f"/api/libraries/{lib_id}/items?limit=0")
    items = res.get("results") or []
    matched = 0
    checked = 0
    for item in items:
        meta = (item.get("media") or {}).get("metadata") or {}
        # Consider unmatched if missing both asin/isbn and description
        if meta.get("asin") or meta.get("isbn") or meta.get("description"):
            continue
        checked += 1
        title = meta.get("title") or ""
        author = meta.get("authorName") or ""
        try:
            r = _abs_match_item(cfg, item["id"], title=title, author=author)
            if r.get("updated"):
                matched += 1
        except Exception:
            pass
    return {"checked": checked, "matched": matched, "total": len(items)}


def _download_fullaudiobooks(d):
    fmt = _dl_format(d)
    tmp_dir = _dl_workspace(d["id"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    tmp_mp3 = tmp_dir / "tmp.mp3"
    state = _load_dl_state(tmp_dir)

    transfer_ready = bool(
        state.get("transfer_complete")
        and _http_file_is_verified_complete(tmp_mp3)
    )
    if not transfer_ready:
        src = stream_url_for(d["source_id"])
        update_download(d["id"], detail="Downloading")
        try:
            _stream_to_file(src, tmp_mp3, d["id"], "Downloading")
        except _DownloadCancelled:
            raise
        except Exception as e:
            # If the primary stream already wrote partial bytes, try one Range resume
            # against it before falling back to the alternate audio_url.
            part_p = tmp_mp3.with_name(tmp_mp3.name + ".part")
            resumed_ok = False
            if part_p.exists() and part_p.stat().st_size > 0:
                try:
                    _stream_to_file(src, tmp_mp3, d["id"], "Downloading")
                    resumed_ok = True
                except _DownloadCancelled:
                    raise
                except Exception as e2:
                    e = e2
            if not resumed_ok:
                audio_url = d.get("audio_url") or ""
                if not audio_url:
                    fresh = get_fullaudiobooks_book(d["source_id"])
                    if fresh:
                        audio_url = fresh.get("audio_url", "")
                if not audio_url:
                    raise RuntimeError("No audio URL for %s (%s)" % (d["title"], _safe_err_text(e)))
                _stream_to_file(audio_url, tmp_mp3, d["id"], "Downloading")
        _update_dl_state(tmp_dir, transfer_complete=True, input_file=tmp_mp3.name)

    _check_cancelled(d["id"])
    _verify_audio(tmp_mp3)
    audio_info = _probe_audio_info(tmp_mp3)
    total = _probe_duration(tmp_mp3)
    embedded = _embedded_chapter_boundaries(tmp_mp3)
    has_embedded_chapters = bool(embedded and (not total or embedded[-1] <= total * 1.15))
    already_aac = (audio_info.get("codec_name") == "aac")

    chapters = []
    if already_aac:
        # Already AAC/M4B — place directly without re-encoding
        out_path = book_output_path(d["author"], d["title"], "m4b")
        _place_file_atomic(tmp_mp3, out_path)
        out_fmt = "m4b"
        done_detail = f"Done ({len(embedded) + 1} chapters)" if has_embedded_chapters else "Done"
    elif fmt == "m4b" and not has_embedded_chapters:
        # Single MP3 without chapters — detect chapter breaks and convert to chaptered M4B
        conv_dir = _prepare_clean_dir(tmp_dir / "conv")
        tmp_m4b = conv_dir / "out.m4b"
        update_download(d["id"], status="converting", detail="Detecting chapters", progress_pct=0)

        def _on_detect_progress(pct, cur_sec, speed_str, eta):
            parts = ["Detecting chapters"]
            if pct is not None:
                parts.append(f"{pct}%")
            if eta is not None:
                parts.append(_fmt_eta(eta))
            update_download(d["id"], status="converting", detail=" · ".join(parts), progress_pct=pct)

        try:
            chapters = _detect_chapters(tmp_mp3, total_sec=total, on_progress=_on_detect_progress)
        except _DownloadCancelled:
            raise
        except Exception:
            chapters = []
        base_label = f"Converting to M4B ({len(chapters) + 1} chapters)" if chapters else "Converting to M4B"
        update_download(d["id"], status="converting", detail=base_label, progress_pct=0)

        def _on_conv_progress(pct, cur_sec, speed_str, eta):
            parts = [base_label]
            if pct is not None:
                parts.append(f"{pct}%")
            if speed_str:
                parts.append(speed_str)
            if eta is not None:
                parts.append(_fmt_eta(eta))
            update_download(d["id"], status="converting", detail=" · ".join(parts), progress_pct=pct)

        _convert_to_m4b(tmp_mp3, d["title"], d["author"], d["narrator"], d["cover_url"], tmp_m4b,
                        chapters=chapters, on_progress=_on_conv_progress, work_dir=conv_dir)
        _verify_audio(tmp_m4b)
        out_path = book_output_path(d["author"], d["title"], "m4b")
        _place_file_atomic(tmp_m4b, out_path)
        out_fmt = "m4b"
        done_detail = f"Done ({len(chapters) + 1} chapters)" if chapters else "Done"
    else:
        # Either user chose MP3, or the MP3 already has embedded chapters — skip conversion
        out_path = book_output_path(d["author"], d["title"], "mp3")
        _place_file_atomic(tmp_mp3, out_path)
        out_fmt = "mp3"
        done_detail = f"Done ({len(embedded) + 1} chapters)" if has_embedded_chapters else "Done"
    lib_size = Path(out_path).stat().st_size
    _complete_download(d["id"], path=str(out_path),
                       size_bytes=lib_size, detail=done_detail, progress_pct=100, format=out_fmt)
    _cleanup_workspace(d["id"])


def _chapters_verified_from_state(tmp_dir, state):
    """Return list of verified chapter Paths if all chapters already completed, else None."""
    if not state.get("transfer_complete"):
        return None
    ch_state = state.get("chapters") or {}
    count = int(ch_state.get("count") or 0)
    completed = ch_state.get("completed") or {}
    if count <= 0:
        return None
    paths = []
    for i in range(count):
        rec = completed.get(str(i))
        if not isinstance(rec, dict) or not rec.get("completed"):
            return None
        dest = Path(tmp_dir) / (rec.get("file") or f"{i:03d}.mp3")
        url_h = rec.get("url_hash") or ""
        rec_sz = rec.get("size")
        if not url_h or not isinstance(rec_sz, int):
            return None
        if not _http_file_is_verified_complete(dest, resource_key="url:" + url_h, expected_size=rec_sz):
            return None
        paths.append(dest)
    return paths


def _download_chapters(d, src, transform=None):
    fmt = _dl_format(d)
    tmp_dir = _dl_workspace(d["id"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    state = _load_dl_state(tmp_dir)
    book_title = (src or {}).get("title") or d.get("title") or "audiobook"
    book_author = (src or {}).get("author") or d.get("author") or "Unknown Author"
    book_cover = (src or {}).get("cover_url") or d.get("cover_url") or ""

    chapter_paths = _chapters_verified_from_state(tmp_dir, state)
    if chapter_paths is None:
        chapters = list((src or {}).get("chapter_urls") or [])
        if transform:
            chapters = [transform(u) for u in chapters if u]
        chapters = [u for u in chapters if u]
        if not chapters:
            raise RuntimeError("No audio chapters found for %s" % d["title"])

        ch_state = state.get("chapters") if isinstance(state.get("chapters"), dict) else {}
        completed = ch_state.get("completed") if isinstance(ch_state.get("completed"), dict) else {}
        ch_state = {"count": len(chapters), "completed": dict(completed)}
        state["chapters"] = ch_state
        state["transfer_complete"] = False
        _save_dl_state(tmp_dir, state)

        total_ch = len(chapters)
        already_done = sum(
            1 for idx, url in enumerate(chapters)
            if isinstance(ch_state["completed"].get(str(idx)), dict)
            and ch_state["completed"][str(idx)].get("completed")
            and ch_state["completed"][str(idx)].get("url_hash") == _url_hash(url)
            and _http_file_is_verified_complete(
                tmp_dir / f"{idx:03d}.mp3",
                resource_key="url:" + _url_hash(url),
                expected_size=ch_state["completed"][str(idx)].get("size"),
            )
        )
        if already_done:
            update_download(
                d["id"],
                detail="Resuming chapters (%d/%d complete)" % (already_done, total_ch),
                progress_pct=int(already_done / total_ch * 95),
            )
        else:
            update_download(d["id"], detail="Downloading chapters (0/%d)" % total_ch)

        chapter_paths = []
        for i, url in enumerate(chapters):
            _check_cancelled(d["id"])
            dest = tmp_dir / f"{i:03d}.mp3"
            uh = _url_hash(url)
            rec = ch_state["completed"].get(str(i))
            is_done = (
                isinstance(rec, dict)
                and rec.get("completed") is True
                and rec.get("url_hash") == uh
                and isinstance(rec.get("size"), int)
                and _http_file_is_verified_complete(dest, resource_key="url:" + uh, expected_size=rec["size"])
            )
            if not is_done:
                last_emit = [0.0]

                def _on_ch_prog(done_b, total_b, idx=i):
                    now = time.monotonic()
                    if now - last_emit[0] < 1.5 and (not total_b or done_b < total_b):
                        return
                    last_emit[0] = now
                    ch_frac = (done_b / total_b) if (total_b and total_b > 0) else 0.0
                    pct = min(95, max(0, int(((idx + ch_frac) / total_ch) * 95)))
                    if total_b:
                        ch_pct = min(100, int(done_b / total_b * 100))
                        det = "Chapter %d/%d (%d%%)" % (idx + 1, total_ch, ch_pct)
                    else:
                        det = "Chapter %d/%d (%d MB)" % (idx + 1, total_ch, done_b // (1024 * 1024))
                    update_download(d["id"], detail=det, progress_pct=pct)

                _stream_to_file(
                    url,
                    dest,
                    d["id"],
                    "Chapter %d/%d" % (i + 1, total_ch),
                    resource_key="url:" + uh,
                    on_progress=_on_ch_prog,
                )
                ch_state["completed"][str(i)] = {
                    "completed": True,
                    "file": dest.name,
                    "url_hash": uh,
                    "size": dest.stat().st_size,
                }
                _save_dl_state(tmp_dir, state)
            chapter_paths.append(dest)
            update_download(
                d["id"],
                detail="Chapter %d/%d" % (i + 1, total_ch),
                progress_pct=int((i + 1) / total_ch * 95),
            )

        state["transfer_complete"] = True
        _save_dl_state(tmp_dir, state)

    _check_cancelled(d["id"])

    # Multi-chapter MP3 downloads already have separate chapter files — place them non-destructively
    # into <Author>/<Title>/ without re-encoding (Audiobookshelf handles multi-MP3 folders natively).
    if len(chapter_paths) > 1:
        _verify_audio(chapter_paths[0])
        book_dir = book_output_path(book_author, book_title, "mp3").parent
        placements = [
            (cp, book_dir / f"Chapter {idx:03d}.mp3")
            for idx, cp in enumerate(chapter_paths, 1)
        ]
        total_bytes = 0
        first_out = None
        for src_p, dest in placements:
            _check_cancelled(d["id"])
            _place_file_atomic(src_p, dest)
            total_bytes += dest.stat().st_size
            if first_out is None:
                first_out = dest
        _complete_download(d["id"], path=str(first_out),
                           size_bytes=total_bytes, detail=f"Done ({len(chapter_paths)} chapters)",
                           progress_pct=100, format="mp3")
        _cleanup_workspace(d["id"])
        return

    # Single-file fallback: only chapter & convert if it's an MP3 without embedded chapters
    single_mp3 = chapter_paths[0]
    _verify_audio(single_mp3)
    total = _probe_duration(single_mp3)
    embedded = _embedded_chapter_boundaries(single_mp3)
    has_embedded = bool(embedded and (not total or embedded[-1] <= total * 1.15))
    if fmt == "m4b" and not has_embedded:
        conv_dir = _prepare_clean_dir(tmp_dir / "conv")
        tmp_m4b = conv_dir / "out.m4b"
        update_download(d["id"], status="converting", detail="Detecting chapters", progress_pct=0)
        det_chapters = _detect_chapters(single_mp3, total_sec=total)
        base_label = f"Converting to M4B ({len(det_chapters) + 1} chapters)" if det_chapters else "Converting to M4B"
        update_download(d["id"], status="converting", detail=base_label, progress_pct=0)

        def _on_conv_progress(pct, cur_sec, speed_str, eta):
            parts = [base_label]
            if pct is not None:
                parts.append(f"{pct}%")
            if speed_str:
                parts.append(speed_str)
            if eta is not None:
                parts.append(_fmt_eta(eta))
            update_download(d["id"], status="converting", detail=" · ".join(parts), progress_pct=pct)

        _convert_to_m4b(single_mp3, book_title, book_author, "", book_cover, tmp_m4b,
                        chapters=det_chapters, on_progress=_on_conv_progress, work_dir=conv_dir)
        _verify_audio(tmp_m4b)
        out_path = book_output_path(book_author, book_title, "m4b")
        _place_file_atomic(tmp_m4b, out_path)
        out_fmt = "m4b"
        done_detail = f"Done ({len(det_chapters) + 1} chapters)" if det_chapters else "Done"
    else:
        out_path = book_output_path(book_author, book_title, "mp3")
        _place_file_atomic(single_mp3, out_path)
        out_fmt = "mp3"
        done_detail = f"Done ({len(embedded) + 1} chapters)" if has_embedded else "Done"

    lib_size = Path(out_path).stat().st_size
    _complete_download(d["id"], path=str(out_path),
                       size_bytes=lib_size, detail=done_detail, progress_pct=100, format=out_fmt)
    _cleanup_workspace(d["id"])


def _download_audioblive(d):
    tmp_dir = _dl_workspace(d["id"])
    state = _load_dl_state(tmp_dir)
    src = None if _chapters_verified_from_state(tmp_dir, state) is not None else get_audioblive_book(d["source_id"])
    _download_chapters(d, src, audioblive_proxy_url)


def _download_goldenaudiobooks(d):
    tmp_dir = _dl_workspace(d["id"])
    state = _load_dl_state(tmp_dir)
    src = None if _chapters_verified_from_state(tmp_dir, state) is not None else get_goldenaudiobooks_book(d["source_id"])
    _download_chapters(d, src, _golden_audio_url)


def _download_librivox(d):
    tmp_dir = _dl_workspace(d["id"])
    state = _load_dl_state(tmp_dir)
    src = None if _chapters_verified_from_state(tmp_dir, state) is not None else get_librivox_book(d["source_id"])
    _download_chapters(d, src)


# ---------------------------------------------------------------------------
# Library file actions (rename / split / delete books already on the server)
# ---------------------------------------------------------------------------

_LIBRARY_LOCK = threading.Lock()
_library_cache = {"at": 0.0, "root": "", "items": []}


class LibraryError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def _library_resolve(rel):
    """Map a library-relative path to a real path that is strictly inside the library."""
    rel = str(rel or "").replace("\\", "/").strip().strip("/")
    if not rel or "\x00" in rel:
        raise LibraryError("path required")
    parts = rel.split("/")
    if any(p in ("", ".", "..") for p in parts) or len(parts) > 3:
        raise LibraryError("Invalid path")
    lib = library_dir().resolve()
    target = (lib / rel).resolve()
    if target == lib or lib not in target.parents:
        raise LibraryError("Path is outside the library")
    if not target.exists():
        raise LibraryError("Not found in the library", 404)
    return lib, target, "/".join(target.relative_to(lib).parts)


def _audio_files_in(path):
    if path.is_file():
        return [path] if path.suffix.lower() in _IRC_AUDIO_EXTS else []
    return sorted(
        [p for p in path.rglob("*") if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS and not p.name.startswith(".")],
        key=_natural_sort_key,
    )


def _library_entry(lib, path):
    files = _audio_files_in(path)
    if not files:
        return None
    rel = path.relative_to(lib).parts
    if len(rel) >= 2:
        author, title = rel[0], (path.stem if path.is_file() else rel[-1])
    else:
        author, title = "", (path.stem if path.is_file() else rel[0])
    size = 0
    mtime = 0.0
    for f in files:
        try:
            st = f.stat()
            size += st.st_size
            mtime = max(mtime, st.st_mtime)
        except OSError:
            pass
    return {
        "path": "/".join(rel),
        "author": author,
        "title": title,
        "is_folder": path.is_dir(),
        "files": len(files),
        "size_bytes": size,
        "formats": sorted({f.suffix.lower().lstrip(".") for f in files}),
        "modified": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(mtime)) if mtime else "",
    }


def library_items(q="", limit=500, refresh=False):
    """Books in the library folder, laid out as <Author>/<Book>/ (or loose files)."""
    lib = library_dir().resolve()
    with _LIBRARY_LOCK:
        c = _library_cache
        if refresh or c["root"] != str(lib) or time.time() - c["at"] > 60:
            items = []
            for top in sorted(lib.iterdir(), key=lambda p: p.name.lower()):
                if top.name.startswith(".") or top.name.startswith("@"):
                    continue
                if top.is_file():
                    e = _library_entry(lib, top)
                    if e:
                        items.append(e)
                    continue
                subdirs = [p for p in sorted(top.iterdir(), key=lambda p: p.name.lower()) if not p.name.startswith(".")]
                loose = [p for p in subdirs if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS]
                book_dirs = [p for p in subdirs if p.is_dir()]
                if loose and not book_dirs:
                    # <Book>/files with no author level.
                    e = _library_entry(lib, top)
                    if e:
                        items.append(e)
                    continue
                for p in book_dirs + loose:
                    e = _library_entry(lib, p)
                    if e:
                        items.append(e)
            c.update(at=time.time(), root=str(lib), items=items)
        items = list(c["items"])
    needle = str(q or "").strip().lower()
    if needle:
        items = [i for i in items if needle in (i["author"] + " " + i["title"]).lower()]
    total = len(items)
    return {"items": items[: max(1, int(limit))], "total": total, "library": str(lib)}


def _library_changed():
    owned_invalidate()
    with _LIBRARY_LOCK:
        _library_cache["at"] = 0.0
    threading.Thread(target=abs_rescan, daemon=True).start()


def abs_rescan():
    """Ask Audiobookshelf to rescan its library. Returns True when the request was sent."""
    cfg = get_settings().get("audiobookshelf") or {}
    if not cfg.get("enabled") or not cfg.get("url") or not cfg.get("apiKey"):
        return False
    try:
        lib_id = _abs_resolve_library_id(cfg)
        if not lib_id:
            return False
        _abs_request(cfg, "POST", f"/api/libraries/{lib_id}/scan")
        return True
    except Exception as e:
        logging.warning("Audiobookshelf rescan failed: %s", e)
        return False


def library_item_detail(rel):
    lib, target, rel = _library_resolve(rel)
    entry = _library_entry(lib, target)
    if not entry:
        raise LibraryError("No audio files there", 404)
    files = _audio_files_in(target)
    base = target if target.is_dir() else target.parent
    groups = _torrent_book_groups(files, base, fallback_title=entry["title"]) if target.is_dir() else []
    entry["file_list"] = [
        {"name": "/".join(f.relative_to(base).parts), "size_bytes": f.stat().st_size} for f in files[:500]
    ]
    entry["split_preview"] = (
        [{"title": sanitize_filename(t), "files": len(fl)} for t, fl in groups] if len(groups) > 1 else []
    )
    return entry


def library_rename(rel, author, title):
    """Move a book to <Author>/<Title>/ and rename its single file to match."""
    lib, target, rel = _library_resolve(rel)
    author = sanitize_filename(str(author or "").strip())
    title = sanitize_filename(str(title or "").strip())
    if not author or not title:
        raise LibraryError("author and title required")
    if not _audio_files_in(target):
        raise LibraryError("No audio files there", 404)
    dest_dir = lib / author / title
    with _LIBRARY_LOCK:
        if target.is_file():
            if dest_dir.exists() and any(dest_dir.iterdir()):
                raise LibraryError("A book already exists at %s/%s" % (author, title), 409)
            dest_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(target), str(dest_dir / (title + target.suffix.lower())))
            old_parent = target.parent
        else:
            same = dest_dir.resolve() == target if dest_dir.exists() else False
            if dest_dir.exists() and not same:
                raise LibraryError("A book already exists at %s/%s" % (author, title), 409)
            if not same:
                dest_dir.parent.mkdir(parents=True, exist_ok=True)
                old_parent = target.parent
                # Two steps so a case-only change works on case-insensitive volumes.
                tmp = target.parent / (".reverb-move-" + uuid.uuid4().hex[:8])
                target.rename(tmp)
                shutil.move(str(tmp), str(dest_dir))
            else:
                old_parent = target.parent
            audio = [p for p in dest_dir.iterdir() if p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS]
            if len(audio) == 1 and audio[0].stem != title:
                audio[0].rename(dest_dir / (title + audio[0].suffix.lower()))
        try:
            if old_parent.resolve() != lib and not any(old_parent.iterdir()):
                old_parent.rmdir()
        except OSError:
            pass
    _library_changed()
    return _library_entry(lib, dest_dir)


def library_split(rel):
    """Split a folder that holds several books into one folder per book."""
    lib, target, rel = _library_resolve(rel)
    if not target.is_dir():
        raise LibraryError("Only folders can be split")
    files = _audio_files_in(target)
    parts = target.relative_to(lib).parts
    author = parts[0] if len(parts) >= 2 else "Unknown Author"
    groups = _torrent_book_groups(files, target, fallback_title=parts[-1])
    if len(groups) < 2:
        raise LibraryError("This folder looks like a single book", 409)
    made = []
    with _LIBRARY_LOCK:
        for group_title, group_files in groups:
            title = sanitize_filename(group_title or "audiobook")
            dest = lib / sanitize_filename(author) / title
            if dest.resolve() == target:
                dest = lib / sanitize_filename(author) / (title + " (book)")
            dest.mkdir(parents=True, exist_ok=True)
            single = len(group_files) == 1
            for idx, f in enumerate(sorted(group_files, key=_natural_sort_key), 1):
                name = (title + f.suffix.lower()) if single else sanitize_filename(f.name)
                out = dest / name
                if out.exists():
                    out = dest / f"{idx:03d} - {name}"
                shutil.move(str(f), str(out))
            made.append(dest)
        # Remove the emptied folder tree, but keep anything that is not ours to delete.
        for d in sorted([p for p in target.rglob("*") if p.is_dir()], key=lambda p: len(p.parts), reverse=True):
            try:
                d.rmdir()
            except OSError:
                pass
        try:
            target.rmdir()
        except OSError:
            pass
    _library_changed()
    return {"books": [e for e in (_library_entry(lib, d) for d in made) if e], "removed_original": not target.exists()}


def library_delete(rel):
    lib, target, rel = _library_resolve(rel)
    entry = _library_entry(lib, target)
    if not entry:
        raise LibraryError("No audio files there", 404)
    if target.is_dir() and len(target.relative_to(lib).parts) == 1:
        # A top-level folder is only a book when it holds audio directly.
        if not any(p.is_file() and p.suffix.lower() in _IRC_AUDIO_EXTS for p in target.iterdir()):
            raise LibraryError("That is an author folder, not a book", 409)
    with _LIBRARY_LOCK:
        parent = target.parent
        if target.is_dir():
            shutil.rmtree(target)
        else:
            target.unlink()
        try:
            if parent.resolve() != lib and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass
    _library_changed()
    return {"deleted": rel, "files": entry["files"], "size_bytes": entry["size_bytes"]}


# Match release tags, not substrings ("Avi" is also an author's name).
_NON_AUDIO_TAG_RE = re.compile(
    r"(?<![^\W_])(?:"
    r"dvd[ ._-]?rip|b[dr][ ._-]?rip|blu[ ._-]?ray|web[ ._-]?(?:dl|rip)|"
    r"hdtv|pdtv|dvdscr|dvdr|remux|xvid|divx|x26[456]|h[ ._-]?26[456]|hevc|av1|mkv|mp4|m4v|wmv|flv|webm|"
    r"(?:480|576|720|1080|1440|2160|4320)[pi]|"
    r"s\d{1,2}[ ._-]*e\d{1,3}(?:[ ._-]*e\d{1,3})*|\d{1,2}x\d{2,3}|"
    r"epub|mobi|pdf|azw3?|kfx|fb2|djvu?|cb[rz]|ebooks?"
    r")(?![^\W_])", re.I,
)
_NON_AUDIO_FILE_RE = re.compile(
    r"\.(?:avi|mkv|mp4|m4v|mov|wmv|flv|webm|mpg|mpe|mpeg|m2ts|mts|ts|vob|ogv|3gp|iso|"
    r"epub|mobi|pdf|azw3?|kfx|fb2|djvu?|cb[rz]|lit|rtf|docx?)(?![^\W_])", re.I,
)
# Ambiguous formats need brackets/extensions; AVI also counts as a trailing release tag.
_NON_AUDIO_FORMAT_RE = re.compile(
    r"[\[({]\s*(?:avi|mkv|mp4|m4v|mov|wmv|flv|webm|mpeg|vob|video|movie|tv|lit|rtf|docx?)\s*[\])}]|"
    r"(?<![^\W_])avi(?=[ ._-]*(?:$|release\b|zip\b|rar\b|7z\b))", re.I,
)


def _non_audiobook_text(value):
    text = unicodedata.normalize("NFKC", html_unescape(urllib.parse.unquote(str(value or ""))))
    return bool(_NON_AUDIO_TAG_RE.search(text) or _NON_AUDIO_FILE_RE.search(text)
                or _NON_AUDIO_FORMAT_RE.search(text))


def is_audiobook_candidate(book):
    """Reject video/ebook release evidence, never scan a synopsis or cover URL.

    This is a negative filter: unknown formats remain eligible. Audio tags do not
    override explicit video/ebook tags, including inside archive names.
    """
    for key in ("title", "filename", "file_name", "raw_title", "release_title"):
        if _non_audiobook_text(book.get(key)):
            return False
    target = str(book.get("audio_url") or "")
    if target.startswith("magnet:?"):
        names = urllib.parse.parse_qs(urllib.parse.urlsplit(target).query).get("dn", [])
    elif target.startswith("!"):
        names = [target.partition(" ")[2]]  # IRC filename, not the bot nickname
    else:
        names = [urllib.parse.urlsplit(target).path.rsplit("/", 1)[-1]]
    return not any(_non_audiobook_text(name) for name in names)


def _is_placeholder_book_record(rec, id):
    if not isinstance(rec, dict):
        return False
    return (
        not rec.get("audio_url")
        and not rec.get("chapter_urls")
        and str(rec.get("title") or "") == str(id)
        and str(rec.get("author") or "") in ("", "Unknown Author")
    )


def find_book_record(source, id):
    """Full book record for a search result or persisted Discover item, by source and id."""
    getters = {
        "fullaudiobooks": get_fullaudiobooks_book, "audioblive": get_audioblive_book,
        "goldenaudiobooks": get_goldenaudiobooks_book, "librivox": get_librivox_book,
        "irc": get_irc_book, "magnet": get_magnet_book, "knaben": get_knaben_book,
        "limetorrents": get_limetorrents_book, "audiobookbay": get_audiobookbay_book,
        "piratebay": get_piratebay_book,
    }
    fn = getters.get(str(source or ""))
    if not fn:
        raise LibraryError("Unknown source")
    persisted = _discover_record_get(source, id)
    b = None
    err = None
    try:
        b = fn(id)
    except Exception as e:
        err = e
    if _is_placeholder_book_record(b, id) and persisted is not None:
        b = None
    if b is None and persisted is not None:
        b = dict(persisted)
    elif isinstance(b, dict) and isinstance(persisted, dict):
        for k in ("title", "author", "narrator", "duration_sec", "cover_url", "audio_url",
                  "chapter_urls", "language", "category", "description"):
            if not b.get(k) and persisted.get(k):
                b[k] = persisted[k]
    if b is None and err is not None:
        raise err
    if isinstance(b, dict):
        if not is_audiobook_candidate(b):
            raise LibraryError("This result is a video or ebook, not an audiobook.")
        b["synopsis"] = book_synopsis(b)
    return b


# Catalogues whose "description" is the publisher's or reader's blurb. Torrent and IRC records only carry
# technical lines there (seeders, size, file names), which are not a synopsis.
_SYNOPSIS_SOURCES = {"fullaudiobooks", "goldenaudiobooks", "librivox", "audioblive"}


def book_synopsis(b):
    """The book's synopsis as plain text, or "" when the catalogue has none."""
    if str(b.get("source") or "") not in _SYNOPSIS_SOURCES:
        return ""
    text = html.unescape(re.sub(r"<[^>]+>", " ", str(b.get("description") or "")))
    text = re.sub(r"[ \t\r\f\v]+", " ", text)
    text = re.sub(r"\s*\n\s*", "\n", text).strip()
    text = re.sub(r"^(?:Publisher'?s Summary|Summary|Description)\s*[:\n]?\s*", "", text, flags=re.I)
    return text[:1500] if len(text) >= 20 else ""


_SOURCE_LABELS = {
    "fullaudiobooks": "Full Audiobooks", "goldenaudiobooks": "Golden Audiobooks", "librivox": "LibriVox",
    "irc": "IRC", "knaben": "Knaben", "limetorrents": "LimeTorrents", "audiobookbay": "AudioBook Bay",
    "piratebay": "The Pirate Bay",
}


# ---------------------------------------------------------------------------
# Books already in Audiobookshelf (hidden from Discover, marked in search)
# ---------------------------------------------------------------------------

_OWNED_TTL = 300
_owned_lock = threading.Lock()
_owned_cache = {"at": 0.0, "key": "", "gen": 0, "index": None}
_owned_snapshot = {"at": 0.0, "key": "", "gen": 0, "index": None}


def _abs_scope_key(cfg=None):
    """Credential-sensitive scope key for Audiobookshelf (URL + libraryId + apiKey hash)."""
    if cfg is None:
        cfg = get_settings().get("audiobookshelf") or {}
    if not cfg.get("enabled") or not cfg.get("url") or not cfg.get("apiKey"):
        return ""
    key_hash = hashlib.sha256(str(cfg.get("apiKey") or "").encode("utf-8", "replace")).hexdigest()[:16]
    raw = "%s|%s|%s" % (
        str(cfg.get("url") or "").strip().rstrip("/"),
        str(cfg.get("libraryId") or "").strip(),
        key_hash,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _owned_generation():
    """Lock-free read of the current owned-cache generation."""
    return int(_owned_snapshot.get("gen") or 0)


def _owned_peek_for_scope(expected_key, now=None, min_at=None):
    """Lock-free peek of an immutable in-memory owned index for an exact ABS scope."""
    if not expected_key:
        return None
    snap = _owned_snapshot
    if snap["index"] is None or snap["key"] != expected_key or snap["at"] <= 0.0:
        return None
    now_t = time.time() if now is None else float(now)
    if (now_t - snap["at"]) >= _OWNED_TTL:
        return None
    if min_at is not None and snap["at"] < float(min_at):
        return None
    return snap["index"]
_OWNED_NOISE = re.compile(
    r"\b(?:unabridged|abridged|audiobooks?|audio book|full cast edition|full cast|updated version(?: \d+)?|"
    r"a novel|dramati[sz]ed|dramati[sz]ation|special edition|anniversary edition)\b"
)
_OWNED_FILLER = {"of", "the", "a", "an", "and", "in", "to", "series", "saga", "trilogy", "chronicles", "cycle"}
_OWNED_NO_AUTHOR = {"unknown", "author", "various", "authors", "and", "the", "anonymous"}


def _owned_norm(text):
    """Reduce a title to comparable words: no brackets, edition notes, volume numbers or punctuation."""
    t = unicodedata.normalize("NFKD", html_unescape(str(text or "")).lower())
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    t = re.sub(r"[\(\[\{][^\)\]\}]*[\)\]\}]", " ", t)
    t = t.replace("&", " and ")
    t = _OWNED_NOISE.sub(" ", t)
    t = re.sub(r"\b(?:book|vol|volume|part|bk)\.?\s*\d+\b", " ", t)
    t = re.sub(r"[^a-z0-9]+", " ", t).strip()
    return re.sub(r"^(?:the|a|an)\s+", "", t)


_OWNED_ALT_TITLE = re.compile(r"\s*[;,:]?\s+or,?\s+(?=(?:the|a|an)\b)", re.I)


def _owned_main_title(text):
    """"Moby-Dick; or, The Whale" -> "Moby-Dick": the part before an old-style alternative title."""
    return _OWNED_ALT_TITLE.split(str(text or ""), maxsplit=1)[0]


def _owned_add_aliases(titles, raw_titles=None):
    """Also file a library book under its main title when it carries an "or, The ..." alternative."""
    for raw, key in list((raw_titles or {}).items()):
        main = _owned_norm(_owned_main_title(raw))
        if main and main != key and main not in titles:
            titles[main] = titles[key]


def _owned_author_tokens(text):
    return {w for w in _owned_norm(text).split() if len(w) >= 3 and w not in _OWNED_NO_AUTHOR}


def _owned_surnames(text):
    """Last name of each author in "A. B. Cee, Dee Eff & Gee Aitch" -> {cee, eff, aitch}.

    First names are shared by too many authors to prove anything, so only surnames count.
    """
    out = set()
    for person in re.split(r",|;|&|\band\b|\bwith\b", html_unescape(str(text or "")), flags=re.I):
        words = [w for w in _owned_norm(person).split() if w not in ("jr", "sr", "ii", "iii", "iv", "phd", "md")]
        if words and len(words[-1]) >= 2 and words[-1] not in _OWNED_NO_AUTHOR:
            out.add(words[-1])
    return out


def owned_index(refresh=False, cfg=None, raise_on_error=False):
    """Titles and author words of every book in the Audiobookshelf library, or None when unavailable.

    Cached for a few minutes with credential-sensitive scoping and generation fencing.
    All network I/O runs outside _owned_lock so warm peeks and HTTP handlers never block.
    """
    global _owned_snapshot
    cfg_snap = dict(cfg) if cfg is not None else dict(get_settings().get("audiobookshelf") or {})
    key = _abs_scope_key(cfg_snap)
    if not key:
        return None
    with _owned_lock:
        c = dict(_owned_cache)
        start_gen = c["gen"]
        if not refresh and c["index"] is not None and c["key"] == key and c["at"] > 0.0 and (time.time() - c["at"]) < _OWNED_TTL:
            return c["index"]
    try:
        lib_id = _abs_resolve_library_id(cfg_snap)
        if not lib_id:
            if raise_on_error:
                raise RuntimeError("Audiobookshelf library unavailable")
            return None
        res = _abs_request(cfg_snap, "GET", f"/api/libraries/{lib_id}/items?limit=0&minified=1", timeout=60)
        titles = {}
        raw_titles = {}
        for item in res.get("results") or []:
            meta = ((item.get("media") or {}).get("metadata")) or {}
            title = _owned_norm(meta.get("title"))
            if not title:
                continue
            raw_titles[str(meta.get("title"))] = title
            entry = titles.setdefault(title, {"authors": set(), "surnames": set(), "series": set()})
            entry["authors"].update(_owned_author_tokens(meta.get("authorName")))
            entry["surnames"].update(_owned_surnames(meta.get("authorName")))
            entry["series"].update(w for w in _owned_norm(meta.get("seriesName")).split() if not w.isdigit())
        count = len(titles)
        _owned_add_aliases(titles, raw_titles)
        frozen_titles = {
            t: {
                "authors": frozenset(v["authors"]),
                "surnames": frozenset(v["surnames"]),
                "series": frozenset(v["series"]),
            }
            for t, v in titles.items()
        }
        index = {"titles": frozen_titles, "count": count}
    except Exception as e:
        logging.warning("Could not read the Audiobookshelf library for owned-book matching: %s", _sanitize_public_error(e))
        if raise_on_error:
            raise
        # Never fallback across credential/scope changes, invalidations, or explicit refreshes.
        with _owned_lock:
            c = _owned_cache
            if (
                not refresh
                and c["index"] is not None
                and c["at"] > 0.0
                and c["key"] == key
                and c["gen"] == start_gen
                and _abs_scope_key() == key
            ):
                return c["index"]
        return None
    live_key = _abs_scope_key()
    now_pub = time.time()
    with _owned_lock:
        if live_key == key and _owned_cache["gen"] == start_gen:
            _owned_cache.update(at=now_pub, key=key, index=index)
            _owned_snapshot = dict(_owned_cache)
            return index
    # Scope or generation departed while fetch was in flight; discard stale result.
    return None


_orig_owned_index = owned_index


def owned_invalidate(mark_discover=True, clear_index=False):
    global _owned_snapshot
    live_key = _abs_scope_key()
    with _owned_lock:
        _owned_cache["gen"] = int(_owned_cache.get("gen") or 0) + 1
        _owned_cache["at"] = 0.0
        if clear_index or (_owned_cache["key"] and _owned_cache["key"] != live_key):
            _owned_cache["index"] = None
            _owned_cache["key"] = ""
        _owned_snapshot = dict(_owned_cache)
    if mark_discover:
        try:
            _discover_on_owned_invalidated()
        except Exception:
            pass


def is_owned(book, index):
    """True when a catalogue entry looks like a book already in the library.

    Catalogue titles are messy ("Title - Author", "Title Series Book 3 Author"), so this compares
    cleaned titles and needs the author to agree. When in doubt it answers False: showing a book
    you already have is harmless, hiding one you do not have is not.
    """
    if not index:
        return False
    titles = index["titles"]
    raw_title = str(book.get("title") or "")
    raw_author = str(book.get("author") or "")
    authors = _owned_author_tokens(raw_author)
    surnames = _owned_surnames(raw_author)
    variants = [raw_title, raw_title.split(" - ")[0], raw_title.split(":")[0], _owned_main_title(raw_title),
                # "Title 1" / "Title, 2": a bare volume number after the title.
                re.sub(r"[\s,#]+\d{1,2}\s*$", "", raw_title)]
    if raw_author and raw_title.lower().rstrip().endswith(raw_author.lower().strip()):
        variants.append(raw_title[: len(raw_title.rstrip()) - len(raw_author.strip())])
    seen = set()
    for v in variants:
        v = _owned_norm(v)
        if not v or v in seen:
            continue
        seen.add(v)
        entry = titles.get(v)
        if entry is None:
            continue
        if surnames & entry["surnames"]:
            return True
        # No author on one side: only trust a long, distinctive title.
        if (not surnames or not entry["surnames"]) and len(v) >= 14 and len(v.split()) >= 3:
            return True
    # "Title Series Book 3 Author": the library title starts the catalogue title, and every
    # word after it is the author's name or the series name Audiobookshelf holds for that book.
    # A sequel ("Dune Messiah" when only "Dune" is owned) has a leftover word and is not matched.
    full = _owned_norm(raw_title + " " + raw_author)
    words = full.split()
    for title, entry in titles.items():
        owners = entry["authors"]
        if len(title) < 4 or not owners or not entry["series"] or not full.startswith(title + " "):
            continue
        rest = set(words[len(title.split()):])
        if not (entry["surnames"] & (rest | surnames)):
            continue
        if not (rest - owners - authors - entry["series"] - _OWNED_FILLER):
            return True
    return False



def server_info(key_meta=None):
    s = get_settings()
    abs_cfg = s.get("audiobookshelf") or {}
    return {
        "name": APP_NAME,
        "version": APP_VERSION,
        "library": s["libraryPath"],
        "format": s["format"],
        "sources": [{"id": k, "label": _SOURCE_LABELS.get(k, k)} for k, on in s["sources"].items() if on],
        "audiobookshelf": bool(abs_cfg.get("enabled") and abs_cfg.get("url") and abs_cfg.get("apiKey")),
        "torbox": bool((s.get("torbox") or {}).get("enabled") and (s.get("torbox") or {}).get("apiKey")),
        "key_name": (key_meta or {}).get("name", ""),
        "capabilities": {"progressive_search": True, "cancel_download": True},
    }


# ---------------------------------------------------------------------------
# Progressive multi-source search jobs (bounded executor, admission, TTL)
# ---------------------------------------------------------------------------

SEARCH_JOB_MAX_WORKERS = 12
SEARCH_JOB_MAX_ACTIVE_PER_OWNER = 4
SEARCH_JOB_MAX_ACTIVE_GLOBAL = 16
SEARCH_JOB_MAX_RETAINED_PER_OWNER = 16
SEARCH_JOB_MAX_RETAINED_GLOBAL = 64
SEARCH_JOB_MAX_PHYSICAL_TASKS_PER_OWNER = 16
SEARCH_JOB_MAX_PHYSICAL_TASKS = 32
SEARCH_JOB_DEADLINE_SEC = 45.0
SEARCH_JOB_TTL_SEC = 180.0

_SEARCH_SOURCE_ORDER = {
    "fullaudiobooks": 0, "goldenaudiobooks": 1, "librivox": 2, "irc": 3,
    "knaben": 6, "limetorrents": 7, "audiobookbay": 10, "piratebay": 11, "magnet": 12,
}

_search_jobs_lock = threading.RLock()
_search_jobs = {}  # search_id -> _SearchJob
_search_physical_global = 0
_search_physical_by_owner = {}  # owner_id -> int physical queued+running tasks
_search_pool_epoch = 0
_search_pool = None
_search_pool_lock = threading.Lock()
_search_owned_pool = None
_search_owned_lock = threading.Lock()
_search_owned_inflight = set()  # (abs_key, abs_gen) currently refreshing


def _search_physical_stats():
    with _search_jobs_lock:
        return {
            "global": int(_search_physical_global),
            "by_owner": dict(_search_physical_by_owner),
        }


def _search_release_physical_slot_locked(owner_id, epoch):
    global _search_physical_global
    if epoch != _search_pool_epoch:
        return
    _search_physical_global = max(0, _search_physical_global - 1)
    cur = _search_physical_by_owner.get(owner_id, 0) - 1
    if cur <= 0:
        _search_physical_by_owner.pop(owner_id, None)
    else:
        _search_physical_by_owner[owner_id] = cur


class SearchJobError(Exception):
    def __init__(self, message, status=400, retry_after=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


def _search_now():
    return time.monotonic()


def _get_search_pool():
    global _search_pool
    with _search_pool_lock:
        if _search_pool is None:
            _search_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=SEARCH_JOB_MAX_WORKERS,
                thread_name_prefix="reverb-search",
            )
        return _search_pool


def _get_search_owned_pool():
    global _search_owned_pool
    with _search_owned_lock:
        if _search_owned_pool is None:
            _search_owned_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=2,
                thread_name_prefix="reverb-search-owned",
            )
        return _search_owned_pool


def _owned_index_cached_only(abs_cfg=None):
    """Non-blocking, lock-free owned-index check for progressive search.

    Returns (index_or_None, should_refresh_bg, abs_key, abs_cfg_snap, abs_gen).
    Never acquires _owned_lock or performs blocking Audiobookshelf HTTP synchronously.
    """
    cfg = dict(abs_cfg) if abs_cfg is not None else dict(get_settings().get("audiobookshelf") or {})
    key = _abs_scope_key(cfg)
    abs_gen = _owned_generation()
    if owned_index is not _orig_owned_index:
        return None, True, key or "__patched__", cfg, abs_gen
    if not key:
        return None, False, "", cfg, abs_gen
    snap = _owned_snapshot
    if snap["index"] is not None and snap["key"] == key and snap["at"] > 0.0 and (time.time() - snap["at"]) < _OWNED_TTL:
        return snap["index"], False, key, cfg, int(snap.get("gen") or 0)
    return None, True, key, cfg, abs_gen


def _search_owned_scope_matches(expected_key, expected_gen):
    if not expected_key:
        return False
    live_gen = _owned_generation()
    if live_gen != expected_gen:
        return False
    live_key = _abs_scope_key()
    if owned_index is not _orig_owned_index:
        return (live_key or "__patched__") == expected_key
    return live_key == expected_key


def _search_schedule_owned_bg(abs_key, abs_cfg, abs_gen):
    if not abs_key:
        return
    token = (abs_key, int(abs_gen))
    with _search_owned_lock:
        if token in _search_owned_inflight or len(_search_owned_inflight) >= 8:
            return
        _search_owned_inflight.add(token)

    cfg_copy = dict(abs_cfg or {})

    def _run():
        try:
            if not _search_owned_scope_matches(abs_key, abs_gen):
                return
            if owned_index is _orig_owned_index:
                idx = owned_index(cfg=cfg_copy)
            else:
                idx = owned_index()
            if idx is None:
                return
            if not _search_owned_scope_matches(abs_key, abs_gen):
                return
            with _search_jobs_lock:
                for job in list(_search_jobs.values()):
                    if job.canceled or job.abs_key != abs_key or job.abs_gen != abs_gen:
                        continue
                    for b in job.books_by_key.values():
                        b["in_library"] = bool(is_owned(b, idx))
                    job.books = sorted(
                        job.books_by_key.values(),
                        key=lambda x: (
                            _SEARCH_SOURCE_ORDER.get(x["source"], 9),
                            str(x.get("title") or "").lower(),
                            str(x.get("source_id") or ""),
                        ),
                    )
        except Exception:
            pass
        finally:
            with _search_owned_lock:
                _search_owned_inflight.discard(token)

    try:
        _get_search_owned_pool().submit(_run)
    except Exception:
        with _search_owned_lock:
            _search_owned_inflight.discard(token)


class _SearchJob:
    def __init__(self, search_id, owner_id, q, source, pending_sources, torbox_badges, abs_key, abs_gen, created_at, deadline_at):
        self.search_id = search_id
        self.owner_id = owner_id
        self.q = q
        self.source = source
        self.pending_sources = list(pending_sources)
        self.completed_sources = []
        self.books_by_key = {}
        self.books = []
        self.errors = {}
        self.done = (len(self.pending_sources) == 0)
        self.canceled = False
        self.timed_out = False
        self.torbox_badges = bool(torbox_badges)
        self.abs_key = abs_key
        self.abs_gen = int(abs_gen)
        self.created_at = created_at
        self.deadline_at = deadline_at
        self.finished_at = created_at if self.done else None
        self.futures = []

    def snapshot(self):
        return {
            "search_id": self.search_id,
            "books": [dict(b) for b in self.books],
            "errors": dict(self.errors),
            "pending_sources": list(self.pending_sources),
            "completed_sources": list(self.completed_sources),
            "done": bool(self.done),
            "torbox_badges": bool(self.torbox_badges),
        }


def _search_enforce_deadline_locked(job, now):
    if not job.done and now >= job.deadline_at:
        job.timed_out = True
        job.done = True
        job.finished_at = job.deadline_at
        for src in list(job.pending_sources):
            job.errors.setdefault(src, "Search timed out")
        job.pending_sources = []
        job.futures = []


def _search_jobs_cleanup_locked(now):
    expired = []
    for sid, job in list(_search_jobs.items()):
        _search_enforce_deadline_locked(job, now)
        if job.done and job.finished_at is not None and (now - job.finished_at) >= SEARCH_JOB_TTL_SEC:
            expired.append(sid)
    for sid in expired:
        _search_jobs.pop(sid, None)


def _search_jobs_evict_completed_locked(owner_id=None):
    """Evict the oldest completed job (optionally scoped to owner_id). Returns True if one was evicted."""
    candidates = [
        (sid, j) for sid, j in _search_jobs.items()
        if j.done and (owner_id is None or j.owner_id == owner_id)
    ]
    if not candidates:
        return False
    candidates.sort(key=lambda kv: (kv[1].finished_at or kv[1].created_at, kv[1].created_at))
    _search_jobs.pop(candidates[0][0], None)
    return True


def _search_jobs_revoke_owner(owner_id):
    """Cancel and purge all progressive search jobs belonging to a revoked access key."""
    now = _search_now()
    with _search_jobs_lock:
        to_drop = [sid for sid, job in _search_jobs.items() if job.owner_id == owner_id]
        for sid in to_drop:
            job = _search_jobs.pop(sid, None)
            if job:
                job.canceled = True
                if not job.done:
                    job.done = True
                    job.pending_sources = []
                    job.finished_at = now
                job.futures = []


def _search_jobs_reset_state():
    """Clear progressive search jobs (test helper)."""
    global _search_physical_global, _search_pool_epoch
    with _search_jobs_lock:
        for job in list(_search_jobs.values()):
            job.canceled = True
            job.done = True
            job.pending_sources = []
            job.futures = []
        _search_jobs.clear()
        _search_pool_epoch += 1
        _search_physical_global = 0
        _search_physical_by_owner.clear()
    with _search_owned_lock:
        _search_owned_inflight.clear()


def _build_progressive_search_tasks(q, source, s):
    src_cfg = s.get("sources") or {}
    tasks = {}
    if (source in ("all", "fullaudiobooks")) and src_cfg.get("fullaudiobooks"):
        tasks["fullaudiobooks"] = lambda: search_fullaudiobooks(q, 20)
    if (source in ("all", "goldenaudiobooks")) and src_cfg.get("goldenaudiobooks"):
        def _golden():
            if search_goldenaudiobooks is _orig_search_goldenaudiobooks:
                return search_goldenaudiobooks(q, 20, probe_duration=False)
            try:
                return search_goldenaudiobooks(q, 20, probe_duration=False)
            except TypeError:
                return search_goldenaudiobooks(q, 20)
        tasks["goldenaudiobooks"] = _golden
    if (source in ("all", "librivox")) and src_cfg.get("librivox"):
        def _librivox():
            if search_librivox is _orig_search_librivox:
                return search_librivox(q, 20, raise_on_error=True)
            try:
                return search_librivox(q, 20, raise_on_error=True)
            except TypeError:
                return search_librivox(q, 20)
        tasks["librivox"] = _librivox
    if (source in ("all", "irc")) and src_cfg.get("irc"):
        tasks["irc"] = lambda: search_irc(q, 25)
    if (source in ("all", "magnet")) and q.startswith("magnet:?"):
        tasks["magnet"] = lambda: search_magnet(q, 1)
    if (source in ("all", "knaben")) and src_cfg.get("knaben"):
        tasks["knaben"] = lambda: search_knaben(q, 20)
    if (source in ("all", "limetorrents")) and src_cfg.get("limetorrents"):
        tasks["limetorrents"] = lambda: search_limetorrents(q, 20)
    if (source in ("all", "audiobookbay")) and src_cfg.get("audiobookbay"):
        tasks["audiobookbay"] = lambda: search_audiobookbay(q, 20)
    if (source in ("all", "piratebay")) and src_cfg.get("piratebay"):
        tasks["piratebay"] = lambda: search_piratebay(q, 20)
    return tasks


def create_search_job(q, source="all", owner_id="anon"):
    global _search_physical_global
    q = str(q or "").strip()
    if not q:
        raise SearchJobError("Query required", status=400)
    source = str(source or "all").strip().lower() or "all"
    s = get_settings()
    tasks = _build_progressive_search_tasks(q, source, s)
    tb = s.get("torbox") or {}
    torbox_badges = bool(tb.get("enabled") and tb.get("apiKey") and tb.get("badge", True))
    owned_cached, need_owned_bg, abs_key, abs_cfg, abs_gen = _owned_index_cached_only(s.get("audiobookshelf"))

    now = _search_now()
    need_slots = len(tasks)
    with _search_jobs_lock:
        _search_jobs_cleanup_locked(now)
        if need_slots:
            owner_active = sum(1 for j in _search_jobs.values() if j.owner_id == owner_id and not j.done)
            if owner_active >= SEARCH_JOB_MAX_ACTIVE_PER_OWNER:
                raise SearchJobError(
                    "Too many active searches. Wait or cancel an earlier search.",
                    status=429,
                    retry_after=2,
                )
            global_active = sum(1 for j in _search_jobs.values() if not j.done)
            if global_active >= SEARCH_JOB_MAX_ACTIVE_GLOBAL:
                raise SearchJobError(
                    "Search queue is busy. Try again shortly.",
                    status=503,
                    retry_after=2,
                )
            owner_phys = _search_physical_by_owner.get(owner_id, 0)
            if owner_phys + need_slots > SEARCH_JOB_MAX_PHYSICAL_TASKS_PER_OWNER:
                raise SearchJobError(
                    "Too many search tasks in progress. Wait for earlier searches to finish.",
                    status=429,
                    retry_after=2,
                )
            if _search_physical_global + need_slots > SEARCH_JOB_MAX_PHYSICAL_TASKS:
                raise SearchJobError(
                    "Search workers are busy. Try again shortly.",
                    status=503,
                    retry_after=2,
                )
        while sum(1 for j in _search_jobs.values() if j.owner_id == owner_id) >= SEARCH_JOB_MAX_RETAINED_PER_OWNER:
            if not _search_jobs_evict_completed_locked(owner_id=owner_id):
                raise SearchJobError("Too many retained searches.", status=429, retry_after=2)
        while len(_search_jobs) >= SEARCH_JOB_MAX_RETAINED_GLOBAL:
            if not _search_jobs_evict_completed_locked(owner_id=None):
                raise SearchJobError("Search queue is busy. Try again shortly.", status=503, retry_after=2)

        # Reserve physical work capacity BEFORE enqueueing anything.
        slot_epoch = _search_pool_epoch
        if need_slots:
            _search_physical_global += need_slots
            _search_physical_by_owner[owner_id] = _search_physical_by_owner.get(owner_id, 0) + need_slots

        search_id = secrets.token_hex(16)
        while search_id in _search_jobs:
            search_id = secrets.token_hex(16)
        job = _SearchJob(
            search_id=search_id,
            owner_id=owner_id,
            q=q,
            source=source,
            pending_sources=list(tasks.keys()),
            torbox_badges=torbox_badges,
            abs_key=abs_key,
            abs_gen=abs_gen,
            created_at=now,
            deadline_at=now + SEARCH_JOB_DEADLINE_SEC,
        )
        _search_jobs[search_id] = job
        initial_snap = job.snapshot()

    if tasks and need_owned_bg:
        _search_schedule_owned_bg(abs_key, abs_cfg, abs_gen)

    if tasks:
        pool = _get_search_pool()

        def _run_provider(job_ref, src_name, fn):
            try:
                with _search_jobs_lock:
                    _search_enforce_deadline_locked(job_ref, _search_now())
                    if job_ref.done or job_ref.canceled or job_ref.timed_out:
                        return
                results = None
                err_msg = None
                try:
                    results = fn()
                except Exception as e:
                    err_msg = _sanitize_public_error(e, query=job_ref.q, default="Search failed")
                cur_owned = None
                if job_ref.abs_key and _search_owned_scope_matches(job_ref.abs_key, job_ref.abs_gen):
                    cur_owned = _owned_peek_for_scope(job_ref.abs_key)
                    if cur_owned is None and owned_cached is not None:
                        cur_owned = owned_cached
                now_fin = _search_now()
                with _search_jobs_lock:
                    _search_enforce_deadline_locked(job_ref, now_fin)
                    if job_ref.done or job_ref.canceled or job_ref.timed_out:
                        return
                    if err_msg is not None:
                        job_ref.errors[src_name] = err_msg
                    else:
                        for raw in results or []:
                            if not isinstance(raw, dict):
                                continue
                            if not is_audiobook_candidate(raw):
                                continue
                            b = dict(raw)
                            b_src = str(b.get("source") or src_name)
                            b_sid = str(b.get("source_id") or "")
                            b["source"] = b_src
                            b["source_id"] = b_sid
                            b["in_library"] = bool(is_owned(b, cur_owned)) if cur_owned else False
                            dk = (b_src, b_sid)
                            if dk not in job_ref.books_by_key:
                                job_ref.books_by_key[dk] = b
                        job_ref.books = sorted(
                            job_ref.books_by_key.values(),
                            key=lambda x: (
                                _SEARCH_SOURCE_ORDER.get(x["source"], 9),
                                str(x.get("title") or "").lower(),
                                str(x.get("source_id") or ""),
                            ),
                        )
                    if src_name in job_ref.pending_sources:
                        job_ref.pending_sources.remove(src_name)
                    if src_name not in job_ref.completed_sources:
                        job_ref.completed_sources.append(src_name)
                    if not job_ref.pending_sources:
                        job_ref.done = True
                        job_ref.finished_at = now_fin
            finally:
                with _search_jobs_lock:
                    _search_release_physical_slot_locked(job_ref.owner_id, slot_epoch)

        futs = []
        for src_name, fn in tasks.items():
            try:
                futs.append(pool.submit(_run_provider, job, src_name, fn))
            except Exception as e:
                with _search_jobs_lock:
                    _search_release_physical_slot_locked(owner_id, slot_epoch)
                    if not job.done and not job.canceled:
                        job.errors[src_name] = _sanitize_public_error(e, query=job.q, default="Search failed")
                        if src_name in job.pending_sources:
                            job.pending_sources.remove(src_name)
                        if src_name not in job.completed_sources:
                            job.completed_sources.append(src_name)
                        if not job.pending_sources:
                            job.done = True
                            job.finished_at = _search_now()
        with _search_jobs_lock:
            if not job.done and not job.canceled:
                job.futures.extend(futs)

    return initial_snap


def get_search_job(search_id, owner_id="anon"):
    now = _search_now()
    with _search_jobs_lock:
        _search_jobs_cleanup_locked(now)
        job = _search_jobs.get(str(search_id or ""))
        if not job or job.owner_id != owner_id:
            return None
        _search_enforce_deadline_locked(job, now)
        if job.done and job.finished_at is not None and (now - job.finished_at) >= SEARCH_JOB_TTL_SEC:
            _search_jobs.pop(job.search_id, None)
            return None
        return job.snapshot()


def cancel_search_job(search_id, owner_id="anon"):
    now = _search_now()
    with _search_jobs_lock:
        _search_jobs_cleanup_locked(now)
        job = _search_jobs.get(str(search_id or ""))
        if not job or job.owner_id != owner_id:
            return None
        _search_enforce_deadline_locked(job, now)
        if job.done and job.finished_at is not None and (now - job.finished_at) >= SEARCH_JOB_TTL_SEC:
            _search_jobs.pop(job.search_id, None)
            return None
        job.canceled = True
        if not job.done:
            job.done = True
            job.pending_sources = []
            job.finished_at = now
        job.futures = []
        return job.snapshot()



def id_dir(id):
    return "dl-" + id


# ---------------------------------------------------------------------------
# HTTP app
# ---------------------------------------------------------------------------

HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Reverb — Audiobooks</title>
<link rel="icon" href="/logo.svg" type="image/svg+xml">
<style>
  :root {
    --bg: #0c0a09; --surface: #1c1917; --surface-2: #292524; --border: #44403c;
    --text: #fafaf9; --muted: #a8a29e; --amber: #f59e0b; --amber-light: #fbbf24;
    --green: #34d399; --red: #f87171; --blue: #60a5fa;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    -webkit-font-smoothing: antialiased; }
  header { position: sticky; top: 0; z-index: 50; background: rgba(12,10,9,0.92);
    backdrop-filter: blur(12px); border-bottom: 1px solid var(--border); }
  .header-inner { max-width: 1100px; margin: 0 auto; padding: 0 16px;
    display: flex; align-items: center; gap: 14px; height: 58px; }
  .logo { display: flex; align-items: center; gap: 10px; text-decoration: none; color: var(--text); font-weight: 800; font-size: 1.15rem; letter-spacing: -0.02em; }
  .logo img { width: 32px; height: 32px; }
  nav { display: flex; gap: 4px; margin-left: auto; }
  nav a { color: var(--muted); text-decoration: none; padding: 7px 12px; border-radius: 8px; font-size: 0.86rem; font-weight: 600; }
  nav a:hover { color: var(--text); background: var(--surface); }
  nav a.active { color: var(--amber-light); background: var(--surface); }
  main { max-width: 1100px; margin: 0 auto; padding: 20px 16px 80px; }
  h1 { font-size: 1.7rem; margin: 8px 0 4px; letter-spacing: -0.02em; }
  .muted { color: var(--muted); }
  .search-row { display: flex; gap: 10px; margin: 20px 0; }
  .search-row input { flex: 1; background: var(--surface); border: 1px solid var(--border); color: var(--text); padding: 13px 16px; border-radius: 12px; font-size: 1rem; outline: none; }
  .search-row input:focus { border-color: var(--amber); }
  .search-row button { background: var(--amber); color: #1c1917; border: 0; padding: 0 22px; border-radius: 12px; font-weight: 700; font-size: 1rem; cursor: pointer; }
  .search-row button:hover { background: var(--amber-light); }
  .chips { display: flex; gap: 8px; margin-bottom: 14px; flex-wrap: wrap; }
  .chip { border: 1px solid var(--border); background: var(--surface); color: var(--muted); padding: 6px 13px; border-radius: 999px; cursor: pointer; font-size: 0.8rem; font-weight: 600; }
  .chip.on { border-color: var(--amber); color: var(--amber-light); background: rgba(245,158,11,0.12); }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(180px, 1fr)); gap: 14px; }
  .card { background: var(--surface); border: 1px solid var(--border); border-radius: 14px; overflow: hidden; cursor: pointer; transition: transform 0.15s, border-color 0.15s; display: flex; flex-direction: column; }
  .card:hover { transform: translateY(-3px); border-color: var(--amber); }
  .card img.cover { width: 100%; aspect-ratio: 2/3; object-fit: cover; background: var(--surface-2); display: block; }
  .card .body { padding: 10px 12px 12px; }
  .card .t { font-weight: 700; font-size: 0.86rem; line-height: 1.3; }
  .card .a { color: var(--muted); font-size: 0.75rem; margin-top: 3px; }
  .card .d { color: var(--amber-light); font-size: 0.72rem; margin-top: 6px; font-weight: 600; }
  .modal-backdrop { position: fixed; inset: 0; background: rgba(0,0,0,0.6); display: none; z-index: 100; align-items: center; justify-content: center; padding: 18px; }
  .modal-backdrop.open { display: flex; }
  .modal { background: var(--surface); border: 1px solid var(--border); border-radius: 18px; max-width: 620px; width: 100%; max-height: 88vh; overflow: auto; padding: 22px; }
  .modal h2 { margin: 0 0 4px; letter-spacing: -0.02em; }
  .modal .meta { display: flex; gap: 18px; margin: 12px 0; color: var(--muted); font-size: 0.82rem; flex-wrap: wrap; }
  .modal .meta b { color: var(--text); font-weight: 600; }
  .modal .cover-row { display: flex; gap: 16px; }
  .modal .cover-row img { width: 130px; aspect-ratio: 2/3; object-fit: cover; border-radius: 8px; background: var(--surface-2); flex-shrink: 0; }
  .modal p { color: #d6d3d1; font-size: 0.88rem; line-height: 1.6; }
  .btn { background: var(--amber); color: #1c1917; border: 0; padding: 11px 22px; border-radius: 11px; font-weight: 700; font-size: 0.9rem; cursor: pointer; }
  .btn:hover { background: var(--amber-light); }
  .btn:disabled { opacity: 0.5; cursor: default; }
  .btn.secondary { background: var(--surface-2); color: var(--text); border: 1px solid var(--border); }
  .btn.ghost { background: transparent; color: var(--muted); }
  .list { display: flex; flex-direction: column; gap: 10px; }
  .dl-row { display: flex; align-items: center; gap: 14px; background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 10px 14px; }
  .dl-row img { width: 44px; height: 60px; object-fit: cover; border-radius: 5px; background: var(--surface-2); flex-shrink: 0; }
  .dl-row .t { font-weight: 700; font-size: 0.88rem; }
  .dl-row .a { color: var(--muted); font-size: 0.76rem; }
  .dl-row .right { margin-left: auto; text-align: right; }
  .badge { display: inline-block; padding: 3px 9px; border-radius: 999px; font-size: 0.7rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }
  .badge.queued { background: #3f3f46; color: #d4d4d8; }
  .badge.downloading { background: rgba(245,158,11,0.18); color: var(--amber-light); }
  .badge.converting { background: rgba(96,165,250,0.18); color: var(--blue); }
  .badge.done { background: rgba(52,211,153,0.18); color: var(--green); }
  .badge.failed { background: rgba(248,113,113,0.18); color: var(--red); }
  .badge.cancelled { background: #3f3f46; color: #a1a1aa; }
  .bar { height: 6px; background: var(--surface-2); border-radius: 4px; overflow: hidden; margin-top: 8px; }
  .bar > div { height: 100%; background: linear-gradient(90deg, var(--amber), var(--amber-light)); transition: width 0.4s; }
  .bar.converting > div { background: linear-gradient(90deg, #3b82f6, var(--blue)); }
  .form-group { background: var(--surface); border: 1px solid var(--border); border-radius: 14px; padding: 18px 18px 6px; margin-bottom: 14px; }
  .form-group h3 { margin: 0 0 12px; font-size: 0.95rem; }
  .form-group label { display: block; color: var(--muted); font-size: 0.78rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.05em; margin: 10px 0 5px; }
  .form-group input[type=text], .form-group input[type=password], .form-group select { width: 100%; background: var(--surface-2); border: 1px solid var(--border); color: var(--text); padding: 10px 12px; border-radius: 9px; font-size: 0.95rem; font-family: ui-monospace, monospace; outline: none; }
  .form-group input[type=text]:focus, .form-group input[type=password]:focus { border-color: var(--amber); }
  .radio-row { display: flex; gap: 10px; margin-top: 4px; }
  .radio-row label { flex: 1; margin: 0; padding: 12px; border: 1px solid var(--border); border-radius: 10px; cursor: pointer; text-transform: none; letter-spacing: 0; font-size: 0.9rem; color: var(--text); font-weight: 600; text-align: center; }
  .radio-row label.on { border-color: var(--amber); background: rgba(245,158,11,0.12); color: var(--amber-light); }
  .toggle-row { display: flex; gap: 10px; align-items: center; }
  .toggle { position: relative; width: 46px; height: 26px; border-radius: 999px; background: var(--surface-2); border: 1px solid var(--border); cursor: pointer; transition: 0.2s; flex-shrink: 0; }
  .toggle.on { background: var(--amber); border-color: var(--amber); }
  .toggle .knob { position: absolute; top: 3px; left: 3px; width: 18px; height: 18px; border-radius: 50%; background: #fafaf9; transition: 0.2s; }
  .toggle.on .knob { left: 23px; background: #1c1917; }
  .toggle-row span { font-weight: 600; font-size: 0.9rem; }
  .toast { position: fixed; bottom: 22px; left: 50%; transform: translateX(-50%) translateY(20px); background: var(--surface-2); border: 1px solid var(--border); border-radius: 12px; padding: 12px 18px; font-size: 0.85rem; opacity: 0; pointer-events: none; transition: 0.3s; z-index: 200; }
  .toast.show { opacity: 1; transform: translateX(-50%) translateY(0); }
  .empty { text-align: center; padding: 60px 20px; color: var(--muted); }
  .empty img { width: 72px; opacity: 0.6; }
  .empty h2 { color: var(--muted); font-weight: 600; }
  .hint { color: var(--muted); font-size: 0.8rem; margin-top: 14px; }
  .source-tag { display: inline-block; font-size: 0.66rem; font-weight: 700; padding: 2px 8px; border-radius: 999px; letter-spacing: 0.05em; text-transform: uppercase; }
  .source-tag.fullaudiobooks { background: rgba(245,158,11,0.18); color: var(--amber-light); }
  .source-tag.audioblive { background: rgba(96,165,250,0.18); color: var(--blue); }
  .source-tag.goldenaudiobooks { background: rgba(234,179,8,0.22); color: #fde047; }
  .source-tag.librivox { background: rgba(52,211,153,0.18); color: var(--green); }
  .source-tag.irc { background: rgba(167,139,250,0.18); color: #c4b5fd; }
  .source-tag.knaben { background: rgba(251,146,60,0.18); color: #fdba74; }
  .source-tag.limetorrents { background: rgba(52,211,153,0.18); color: #6ee7b7; }
  .source-tag.magnet { background: rgba(148,163,184,0.18); color: #cbd5e1; }
  .source-tag.audiobookbay { background: rgba(251,146,60,0.18); color: #fdba74; }
  .source-tag.piratebay { background: rgba(244,114,182,0.18); color: #f9a8d4; }
  .play-bar { margin-top: 14px; }
  .play-bar audio { width: 100%; }
  .discover-head { display: flex; align-items: flex-end; justify-content: space-between; gap: 12px; flex-wrap: wrap; }
  .discover-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .status-line { color: var(--muted); font-size: 0.78rem; margin: 6px 0 0; }
  .status-line .err { color: var(--red); }
  .search-status { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; color: var(--muted); font-size: 0.82rem; margin: 0 0 12px; }
  .search-status.footer { margin: 14px 0 0; padding-top: 10px; border-top: 1px solid var(--border); }
  .search-status .err { color: var(--red); }
  .discover-tabs { display: flex; gap: 6px; margin: 18px 0 12px; border-bottom: 1px solid var(--border); padding-bottom: 10px; flex-wrap: wrap; }
  .dtab { background: transparent; border: 1px solid transparent; color: var(--muted); padding: 8px 15px; border-radius: 10px; cursor: pointer; font-size: 0.88rem; font-weight: 700; transition: 0.15s; }
  .dtab:hover { color: var(--text); background: var(--surface); }
  .dtab.on { color: #1c1917; background: var(--amber); border-color: var(--amber); }
  .genre-bar { display: flex; gap: 7px; flex-wrap: wrap; margin: 4px 0 18px; }
  .genre-chip { border: 1px solid var(--border); background: var(--surface); color: var(--muted); padding: 6px 12px; border-radius: 999px; cursor: pointer; font-size: 0.78rem; font-weight: 600; transition: 0.15s; }
  .genre-chip:hover { color: var(--text); border-color: #78716c; }
  .genre-chip.on { border-color: var(--amber); color: var(--amber-light); background: rgba(245,158,11,0.14); }
  .genre-chip .cnt { opacity: 0.65; font-weight: 500; margin-left: 4px; font-size: 0.72rem; }
  .shelf { margin-top: 26px; }
  .shelf:first-child { margin-top: 10px; }
  .shelf-head { display: flex; align-items: baseline; justify-content: space-between; gap: 12px; margin-bottom: 12px; flex-wrap: wrap; }
  .shelf-title-row { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .shelf-head h2 { margin: 0; font-size: 1.15rem; letter-spacing: -0.01em; }
  .shelf-sub { color: var(--muted); font-size: 0.78rem; margin-top: 2px; }
  .shelf-more { background: transparent; border: 0; color: var(--amber-light); font-size: 0.82rem; font-weight: 600; cursor: pointer; padding: 4px 8px; border-radius: 8px; }
  .shelf-more:hover { background: rgba(245,158,11,0.12); }
  .rail-wrap { position: relative; }
  .rail { display: flex; gap: 14px; overflow-x: auto; scroll-behavior: smooth; padding: 2px 2px 12px; scrollbar-width: thin; scrollbar-color: var(--border) transparent; }
  .rail .card { flex: 0 0 166px; }
  .card .t { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
  .card .a { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .card .stat { color: var(--muted); font-size: 0.7rem; margin-top: 4px; font-weight: 600; }
  .card .stat.tb-cached { color: var(--amber); }
  .rail-btn { position: absolute; top: 36%; transform: translateY(-50%); z-index: 5; width: 34px; height: 34px; border-radius: 50%; border: 1px solid var(--border); background: rgba(28,25,23,0.92); color: var(--text); font-size: 1.1rem; line-height: 1; cursor: pointer; display: flex; align-items: center; justify-content: center; box-shadow: 0 4px 14px rgba(0,0,0,0.45); }
  .rail-btn:hover { border-color: var(--amber); color: var(--amber-light); }
  .rail-btn.prev { left: -10px; }
  .rail-btn.next { right: -10px; }
  @media (max-width: 700px) { .rail-btn { display: none; } .rail .card { flex: 0 0 144px; } }
  .skel-row { display: flex; gap: 14px; overflow: hidden; margin-top: 14px; }
  .skel-card { flex: 0 0 166px; height: 290px; border-radius: 14px; background: linear-gradient(90deg, var(--surface) 25%, var(--surface-2) 50%, var(--surface) 75%); background-size: 200% 100%; animation: sh 1.4s infinite; border: 1px solid var(--border); }
  @keyframes sh { 0% { background-position: 200% 0; } 100% { background-position: -200% 0; } }
  .update-dot { display: inline-block; width: 7px; height: 7px; border-radius: 50%; background: var(--amber); margin-left: 6px; vertical-align: middle; }
  .changelog { border-top: 1px solid var(--border); margin-top: 14px; padding-top: 6px; max-height: 46vh; overflow: auto; }
  .changelog .rel { margin: 12px 0 16px; }
  .changelog .rel-head { display: flex; justify-content: space-between; align-items: baseline; gap: 10px; }
  .changelog .rel-head b { font-size: 0.98rem; }
  .changelog .rel-head a { color: var(--amber-light); font-size: 0.78rem; text-decoration: none; }
  .changelog h4, .changelog h5 { margin: 12px 0 6px; font-size: 0.86rem; color: var(--amber-light); }
  .changelog ul { margin: 6px 0; padding-left: 20px; }
  .changelog li, .changelog p { color: #d6d3d1; font-size: 0.86rem; line-height: 1.55; margin: 4px 0; }
  .changelog code { background: var(--surface-2); padding: 1px 5px; border-radius: 5px; font-size: 0.8rem; }
  .changelog a { color: var(--amber-light); }
  .update-actions { display: flex; gap: 10px; flex-wrap: wrap; margin-top: 16px; }
</style>
</head>
<body>
<header>
  <div class="header-inner">
    <a class="logo" href="#/"><img src="/logo.svg" alt="Reverb logo">Reverb</a>
    <nav id="nav">
      <a href="#/" data-route="/">Search</a>
      <a href="#/discover" data-route="/discover">Discover</a>
      <a href="#/downloads" data-route="/downloads">Downloads</a>
      <a href="#/settings" data-route="/settings">Settings</a>
    </nav>
  </div>
</header>
<main id="app"></main>
<div class="modal-backdrop" id="modalBackdrop"><div class="modal" id="modal"></div></div>
<div class="toast" id="toast"></div>
<script>
const $ = (sel, root=document) => root.querySelector(sel);
const $$ = (sel, root=document) => [...root.querySelectorAll(sel)];
const state = {
  settings: null,
  info: null,
  progressiveSearch: null,
  downloads: [],
  query: '',
  source: 'all',
  discover: { view: 'overview', source: 'all', genre: 'Fantasy' }
};
let pendingDownload = null;

function fmtDuration(sec) {
  if (!sec) return '';
  sec = Math.floor(sec);
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
  return h ? `${h}:${String(m).padStart(2,'0')}:${String(s).padStart(2,'0')}` : `${m}:${String(s).padStart(2,'0')}`;
}
function fmtBytes(b) {
  if (!b) return '';
  const u = ['B','KB','MB','GB']; let i = 0, v = b;
  while (v >= 1024 && i < u.length-1) { v /= 1024; i++; }
  return v.toFixed(v >= 10 ? 0 : 1) + ' ' + u[i];
}

function authKey() { try { return localStorage.getItem('reverbKey') || ''; } catch (e) { return ''; } }
function setAuthKey(k) {
  try { if (k) localStorage.setItem('reverbKey', k); else localStorage.removeItem('reverbKey'); } catch (e) {}
  // The cookie covers cover images and audio, which cannot send a header.
  document.cookie = 'reverb_key=' + encodeURIComponent(k || '') + '; path=/; SameSite=Strict; max-age=' + (k ? 31536000 : 0);
}
async function api(path, opts, retried) {
  opts = opts || {};
  const k = authKey();
  const r = await fetch(path, k ? { ...opts, headers: { ...(opts.headers || {}), 'X-Reverb-Key': k } } : opts);
  const j = await r.json().catch(() => null);
  if (r.status === 401 && !retried) {
    const entered = prompt((j && j.error) || 'This Reverb server needs an access key.');
    if (entered && entered.trim()) { setAuthKey(entered.trim()); return api(path, opts, true); }
  }
  if (!r.ok) throw new Error((j && j.error) || ('HTTP ' + r.status));
  return j;
}

function toast(msg) {
  const t = $('#toast'); t.textContent = msg; t.classList.add('show');
  clearTimeout(t._t); t._t = setTimeout(() => t.classList.remove('show'), 3200);
}

// ---------- routes ----------
function route() {
  const hash = location.hash.replace(/^#/, '') || '/';
  const [path] = hash.split('?');
  if (path !== '/' && path !== '/search') stopActiveSearch(true);
  if (path !== '/discover') stopDiscoverPolling();
  $$('#nav a').forEach(a => a.classList.toggle('active', a.dataset.route === path));
  if (path === '/' || path === '/search') renderHome();
  else if (path === '/discover') renderDiscover();
  else if (path === '/downloads') renderDownloads();
  else if (path === '/settings') renderSettings();
  else renderHome();
}
window.addEventListener('hashchange', route);

// ---------- home ----------
let _searchReqSeq = 0;
let _searchPollTimer = null;
let _searchDeadlineTimer = null;
let _searchPollAbort = null;
let _activeSearchHandle = null; // { id, authKey, deleted }
let _searchInFlightKey = '';
let _searchRenderedFp = '';
let _searchTorboxAsked = new Set();
let _searchCurrentBooks = [];
let _searchCurrentErrors = {};

async function ensureServerInfo() {
  if (state.progressiveSearch !== null) return state.info;
  try {
    const info = await api('/api/info');
    state.info = info;
    state.progressiveSearch = !!(info && info.capabilities && info.capabilities.progressive_search);
  } catch (e) {
    state.progressiveSearch = false;
  }
  return state.info;
}

function cancelSearchJobBestEffort(handle) {
  if (!handle) return;
  const obj = typeof handle === 'string' ? { id: handle, authKey: '', deleted: false } : handle;
  if (!obj.id || obj.deleted) return;
  obj.deleted = true;
  const headers = {};
  if (obj.authKey) headers['X-Reverb-Key'] = obj.authKey;
  try {
    fetch('/api/search/jobs/' + encodeURIComponent(obj.id), {
      method: 'DELETE',
      headers
    }).catch(() => {});
  } catch (e) {}
}

function stopActiveSearch(sendDelete) {
  clearTimeout(_searchPollTimer);
  _searchPollTimer = null;
  clearTimeout(_searchDeadlineTimer);
  _searchDeadlineTimer = null;
  _searchReqSeq++;
  _searchInFlightKey = '';
  const pollAbort = _searchPollAbort;
  _searchPollAbort = null;
  if (pollAbort) { try { pollAbort.abort(); } catch (e) {} }
  const oldHandle = _activeSearchHandle;
  _activeSearchHandle = null;
  if (sendDelete && oldHandle) cancelSearchJobBestEffort(oldHandle);
}

async function _fetchSearchJobPoll(searchId, capturedKey, signal) {
  const headers = {};
  if (capturedKey) headers['X-Reverb-Key'] = capturedKey;
  const opts = { headers };
  if (signal) opts.signal = signal;
  const r = await fetch('/api/search/jobs/' + encodeURIComponent(searchId), opts);
  const j = await r.json().catch(() => null);
  if (!r.ok) throw new Error((j && j.error) || ('HTTP ' + r.status));
  return j;
}

async function renderHome() {
  const app = $('#app');
  // A search can be linked or bookmarked: #/?q=title&source=librivox
  const linked = new URLSearchParams(location.hash.split('?')[1] || '');
  if (linked.get('q') && linked.get('q') !== state.linkedQuery) {
    state.linkedQuery = linked.get('q');
    state.query = linked.get('q');
    if (linked.get('source')) state.source = linked.get('source');
  }
  if (!state.settings) {
    try { state.settings = await api('/api/settings'); } catch (e) { state.settings = { sources: {} }; }
  }
  // Only the catalogues switched on in Settings are offered.
  const enabled = Object.keys(SOURCE_NAMES).filter(k => (state.settings.sources || {})[k]);
  if (state.source !== 'all' && !enabled.includes(state.source)) state.source = 'all';
  const chips = enabled.length > 1
    ? `<button class="chip ${state.source==='all'?'on':''}" data-s="all">All sources</button>` +
      enabled.map(k => `<button class="chip ${state.source===k?'on':''}" data-s="${k}">${escapeHtml(SOURCE_NAMES[k])}</button>`).join('')
    : enabled.map(k => `<button class="chip on" data-s="${k}">${escapeHtml(SOURCE_NAMES[k])}</button>`).join('');
  app.innerHTML = `
    <h1>Find an audiobook</h1>
    <p class="muted">Search the catalogues you have switched on, then send a book to your library.</p>
    <div class="search-row">
      <input id="q" type="text" placeholder="Search by title or author…" value="${escapeHtml(state.query)}" autofocus>
      <button id="doSearch" type="button">Search</button>
    </div>
    <div class="chips" id="chips">${chips}</div>
    <div id="results"><div class="hint">${enabled.length ? 'Search a title or author above.' : 'No catalogues are switched on. Choose some in <a href="#/settings">Settings</a>.'}</div></div>`;
  $('#doSearch').onclick = () => doSearch();
  $('#q').addEventListener('keydown', e => { if (e.key === 'Enter') { e.preventDefault(); doSearch(); } });
  $$('#chips .chip').forEach(c => c.onclick = () => {
    if (state.source === c.dataset.s) return;
    stopActiveSearch(true);
    state.source = c.dataset.s;
    renderHome();
  });
  const q = state.query;
  if (q) doSearch(q);
}

const SOURCE_NAMES = {
  fullaudiobooks: 'Full Audiobooks', goldenaudiobooks: 'Golden Audiobooks', librivox: 'LibriVox', irc: 'IRC',
  knaben: 'Knaben', limetorrents: 'LimeTorrents', audiobookbay: 'AudioBook Bay', piratebay: 'The Pirate Bay'
};

function _searchErrHtml(errs) {
  const errKeys = Object.keys(errs || {});
  return errKeys.length
    ? `<div class="hint" style="margin:0 0 10px;color:var(--red)">${errKeys.map(k => `${escapeHtml(sourceLabel(k))}: ${escapeHtml(errs[k])}`).join(' · ')}</div>`
    : '';
}

function _searchStatusHtml(pending, bookCount, done, notice) {
  const parts = [];
  if (!done) {
    const names = (pending || []).map(sourceLabel).join(', ');
    parts.push(names ? `Still searching: ${escapeHtml(names)}…` : 'Searching…');
    if (bookCount > 0) parts.push(`${bookCount} result${bookCount === 1 ? '' : 's'} so far`);
  }
  if (notice) parts.push(`<span class="err">${escapeHtml(notice)}</span>`);
  if (!parts.length) return '';
  return `<div class="search-status${bookCount > 0 ? ' footer' : ''}" id="searchStatus">${parts.join(' · ')}</div>`;
}

function renderSearchSnapshot(snap, query, seq, notice) {
  if (seq !== _searchReqSeq) return;
  const el = $('#results');
  if (!el) return;
  const books = snap.books || [];
  const errs = snap.errors || {};
  const pending = snap.pending_sources || [];
  const done = !!snap.done;
  _searchCurrentBooks = books;
  _searchCurrentErrors = errs;

  const errHtml = _searchErrHtml(errs);
  const statusHtml = _searchStatusHtml(pending, books.length, done, notice);

  if (!books.length) {
    _searchRenderedFp = '';
    if (!done) {
      el.innerHTML = `${errHtml}${statusHtml || '<div class="hint">Searching…</div>'}`;
    } else if (notice && !Object.keys(errs).length) {
      el.innerHTML = `<div class="empty"><p>${escapeHtml(notice)}</p></div>`;
    } else {
      el.innerHTML = `${errHtml}${statusHtml}<div class="empty"><p>No matches found.</p><p class="hint">Try a title or author — or check another source.</p></div>`;
    }
    return;
  }

  const fp = JSON.stringify([books.map(b => [b.source, b.source_id, b.in_library ? 1 : 0, b.duration_sec || 0]), errs]);
  if (fp !== _searchRenderedFp || !$('#resultsGrid')) {
    const cachedMarks = new Set();
    $$('#resultsGrid .card').forEach(c => {
      const slot = c.querySelector('.tb-slot');
      if (slot && slot.innerHTML) cachedMarks.add(c.dataset.source + ':' + c.dataset.id);
    });
    _searchRenderedFp = fp;
    el.innerHTML = `${errHtml}<div class="grid" id="resultsGrid">${books.map(bookCard).join('')}</div><div id="searchStatusWrap">${statusHtml}</div>`;
    $$('#resultsGrid .card').forEach(c => {
      c.onclick = () => openBook(c.dataset.source, c.dataset.id);
      if (cachedMarks.has(c.dataset.source + ':' + c.dataset.id)) {
        const slot = c.querySelector('.tb-slot');
        if (slot) slot.innerHTML = '<div class="stat tb-cached" title="TorBox already has this torrent, so it downloads straight away">&#9889; Cached on TorBox</div>';
      }
    });
  } else {
    const wrap = $('#searchStatusWrap');
    if (wrap) wrap.innerHTML = statusHtml;
  }

  if (snap.torbox_badges) {
    const freshTorrent = books.filter(b => TORBOX_SOURCES.includes(b.source) && !_searchTorboxAsked.has(b.source + ':' + b.source_id));
    if (freshTorrent.length) {
      freshTorrent.forEach(b => _searchTorboxAsked.add(b.source + ':' + b.source_id));
      torboxBadges(freshTorrent, query, seq);
    }
  }
}

async function runLegacySearch(query, seq) {
  try {
    const j = await api(`/api/search?q=${encodeURIComponent(query)}&source=${encodeURIComponent(state.source)}`);
    if (seq !== _searchReqSeq || !$('#results')) return;
    renderSearchSnapshot({
      books: j.books || [],
      errors: j.errors || {},
      pending_sources: [],
      completed_sources: [],
      done: true,
      torbox_badges: !!j.torbox_badges
    }, query, seq, '');
  } catch (e) {
    if (seq !== _searchReqSeq || !$('#results')) return;
    $('#results').innerHTML = `<div class="empty"><p>Search failed: ${escapeHtml(e.message)}</p></div>`;
  } finally {
    if (seq === _searchReqSeq) _searchInFlightKey = '';
  }
}

async function doSearch(q) {
  const input = $('#q');
  const query = (q !== undefined ? q : (input && input.value) || '').trim();
  if (!query) return;
  const submitKey = query + '|' + state.source;
  if (_searchInFlightKey && _searchInFlightKey === submitKey) return;
  stopActiveSearch(true);
  const seq = _searchReqSeq;
  state.query = query;
  _searchInFlightKey = submitKey;
  _searchRenderedFp = '';
  _searchTorboxAsked = new Set();
  _searchCurrentBooks = [];
  _searchCurrentErrors = {};
  const resultsEl = $('#results');
  if (resultsEl) resultsEl.innerHTML = '<div class="hint">Searching…</div>';

  const deadline = Date.now() + 120000;
  const postAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
  let timedOut = false;

  const onDeadline = () => {
    if (seq !== _searchReqSeq || timedOut) return;
    const rem = deadline - Date.now();
    if (rem > 50) {
      _searchDeadlineTimer = setTimeout(onDeadline, rem);
      return;
    }
    timedOut = true;
    clearTimeout(_searchPollTimer);
    _searchPollTimer = null;
    clearTimeout(_searchDeadlineTimer);
    _searchDeadlineTimer = null;
    _searchInFlightKey = '';
    if (postAbortCtrl) { try { postAbortCtrl.abort(); } catch (e) {} }
    const pollAbort = _searchPollAbort;
    _searchPollAbort = null;
    if (pollAbort) { try { pollAbort.abort(); } catch (e) {} }
    const handle = _activeSearchHandle;
    _activeSearchHandle = null;
    if (handle) cancelSearchJobBestEffort(handle);
    renderSearchSnapshot({
      books: _searchCurrentBooks,
      errors: _searchCurrentErrors,
      pending_sources: [],
      completed_sources: [],
      done: true,
      torbox_badges: false
    }, query, seq, 'Search timed out after 2 minutes; showing results received so far.');
    _searchReqSeq++;
  };
  _searchDeadlineTimer = setTimeout(onDeadline, 120000);

  await ensureServerInfo();
  if (seq !== _searchReqSeq || timedOut) return;

  if (!state.progressiveSearch) {
    clearTimeout(_searchDeadlineTimer);
    _searchDeadlineTimer = null;
    return runLegacySearch(query, seq);
  }

  const capturedKey = authKey();
  let snap;
  try {
    const headers = { 'Content-Type': 'application/json' };
    if (capturedKey) headers['X-Reverb-Key'] = capturedKey;
    const postOpts = {
      method: 'POST',
      headers,
      body: JSON.stringify({ q: query, source: state.source })
    };
    if (postAbortCtrl) postOpts.signal = postAbortCtrl.signal;
    const r = await fetch('/api/search/jobs', postOpts);
    const j = await r.json().catch(() => null);
    if (seq !== _searchReqSeq || timedOut) {
      if (r.ok && j && j.search_id) {
        cancelSearchJobBestEffort({ id: j.search_id, authKey: capturedKey, deleted: false });
      }
      return;
    }
    if (r.status === 404 || r.status === 405) {
      clearTimeout(_searchDeadlineTimer);
      _searchDeadlineTimer = null;
      state.progressiveSearch = false;
      return runLegacySearch(query, seq);
    }
    if (r.status === 401) {
      clearTimeout(_searchDeadlineTimer);
      _searchDeadlineTimer = null;
      const entered = prompt((j && j.error) || 'This Reverb server needs an access key.');
      if (entered && entered.trim()) {
        setAuthKey(entered.trim());
        _searchInFlightKey = '';
        return doSearch(query);
      }
      throw new Error((j && j.error) || 'Access key required');
    }
    if (!r.ok || !j || !j.search_id) {
      throw new Error((j && j.error) || ('HTTP ' + r.status));
    }
    snap = j;
  } catch (e) {
    if (seq !== _searchReqSeq || timedOut || !$('#results')) return;
    clearTimeout(_searchDeadlineTimer);
    _searchDeadlineTimer = null;
    _searchInFlightKey = '';
    $('#results').innerHTML = `<div class="empty"><p>Search failed: ${escapeHtml(e.message)}</p></div>`;
    return;
  }

  const handle = { id: snap.search_id, authKey: capturedKey, deleted: false };
  if (seq !== _searchReqSeq || timedOut) {
    cancelSearchJobBestEffort(handle);
    return;
  }

  if (snap.done) {
    clearTimeout(_searchDeadlineTimer);
    _searchDeadlineTimer = null;
    _activeSearchHandle = null;
    _searchInFlightKey = '';
    renderSearchSnapshot(snap, query, seq, '');
    return;
  }

  _activeSearchHandle = handle;
  renderSearchSnapshot(snap, query, seq, '');

  const poll = async () => {
    if (seq !== _searchReqSeq || timedOut || _activeSearchHandle !== handle) return;
    if (Date.now() >= deadline) {
      onDeadline();
      return;
    }
    const pollCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    _searchPollAbort = pollCtrl;
    try {
      const nextSnap = await _fetchSearchJobPoll(handle.id, handle.authKey, pollCtrl ? pollCtrl.signal : undefined);
      if (_searchPollAbort === pollCtrl) _searchPollAbort = null;
      if (seq !== _searchReqSeq || timedOut || _activeSearchHandle !== handle) return;
      renderSearchSnapshot(nextSnap, query, seq, '');
      if (nextSnap.done) {
        clearTimeout(_searchDeadlineTimer);
        _searchDeadlineTimer = null;
        _activeSearchHandle = null;
        _searchInFlightKey = '';
        return;
      }
      _searchPollTimer = setTimeout(poll, 500);
    } catch (e) {
      if (_searchPollAbort === pollCtrl) _searchPollAbort = null;
      if (seq !== _searchReqSeq || timedOut || _activeSearchHandle !== handle) return;
      clearTimeout(_searchPollTimer);
      _searchPollTimer = null;
      clearTimeout(_searchDeadlineTimer);
      _searchDeadlineTimer = null;
      _activeSearchHandle = null;
      _searchInFlightKey = '';
      cancelSearchJobBestEffort(handle);
      renderSearchSnapshot({
        books: _searchCurrentBooks,
        errors: _searchCurrentErrors,
        pending_sources: [],
        completed_sources: [],
        done: true,
        torbox_badges: false
      }, query, seq, 'Search interrupted: ' + e.message);
    }
  };
  _searchPollTimer = setTimeout(poll, 500);
}

const TORBOX_SOURCES = ['knaben', 'limetorrents', 'audiobookbay', 'piratebay', 'magnet'];
async function torboxBadges(books, query, seq) {
  const items = books.filter(b => TORBOX_SOURCES.includes(b.source)).map(b => ({ source: b.source, source_id: b.source_id }));
  if (!items.length) return;
  let r;
  try { r = await api('/api/torbox/cached', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ items }) }); }
  catch (e) { return; }
  if (seq !== undefined && seq !== _searchReqSeq) return;
  if (state.query !== query || !r || !r.results) return;
  r.results.forEach(x => {
    if (!x.cached) return;
    $$('#results .card').forEach(c => {
      if (c.dataset.source === x.source && c.dataset.id === x.source_id) {
        const slot = c.querySelector('.tb-slot');
        if (slot) slot.innerHTML = '<div class="stat tb-cached" title="TorBox already has this torrent, so it downloads straight away">&#9889; Cached on TorBox</div>';
      }
    });
  });
}

function coverSrc(url) {
  if (!url) return '';
  if (url.startsWith('/api/cover?')) return url;
  return '/api/cover?src=' + encodeURIComponent(url);
}
function _isTorrentish(src) {
  return src === 'irc' || src === 'knaben' || src === 'limetorrents' || src === 'audiobookbay' || src === 'piratebay' || src === 'magnet';
}

function sourceLabel(src) {
  return src === 'fullaudiobooks' ? 'Full Audiobooks' : src === 'audioblive' ? 'AudiobLive' : src === 'goldenaudiobooks' ? 'Golden Audiobooks' : src === 'librivox' ? 'LibriVox' : src === 'irc' ? 'IRC' : src === 'knaben' ? 'Knaben' : src === 'limetorrents' ? 'LimeTorrents' : src === 'audiobookbay' ? 'AudioBook Bay' : src === 'piratebay' ? 'The Pirate Bay' : src === 'magnet' ? 'Magnet' : src;
}

function streamUrl(id) {
  return 'https://fullaudiobooks.com/api/stream/' + encodeURIComponent(id) + '/0';
}
function proxyUrl(url) {
  // mirror the backend audioblive proxy
  const b64 = btoa(unescape(encodeURIComponent(url)));
  return 'https://audiob.live/api/proxy?url=' + b64;
}
function bookCard(b) {
  const cover = b.cover_url ? `<img class="cover" src="${escapeHtml(coverSrc(b.cover_url))}" alt="" loading="lazy">` : `<div class="cover" style="display:flex;align-items:center;justify-content:center;color:var(--muted);aspect-ratio:2/3">♪</div>`;
  return `<div class="card" data-source="${escapeHtml(b.source)}" data-id="${escapeHtml(b.source_id)}">
    ${cover}
    <div class="body">
      <div class="t">${escapeHtml(b.title)}</div>
      <div class="a">${escapeHtml(b.author)}</div>
      ${b.duration_sec ? `<div class="d">${b.duration_estimated ? '~' : ''}${fmtDuration(b.duration_sec)}${(_isTorrentish(b.source) && b.category) ? ' · ' + escapeHtml(b.category) : ''}</div>` : ((_isTorrentish(b.source) && b.category) ? `<div class="d">${escapeHtml(b.category)}</div>` : '')}
      ${b.stat ? `<div class="stat">${escapeHtml(b.stat)}</div>` : ''}
      ${b.in_library ? `<div class="stat" style="color:var(--green)">In your library</div>` : ''}
      <div class="tb-slot"></div>
      <div style="margin-top:6px"><span class="source-tag ${escapeHtml(b.source)}">${escapeHtml(sourceLabel(b.source))}</span></div>
    </div>
  </div>`;
}

// ---------- discover ----------
let _discoverReqSeq = 0;
let _discoverPollTimer = null;
let _discoverHasShelves = false;

function stopDiscoverPolling() {
  clearTimeout(_discoverPollTimer);
  _discoverPollTimer = null;
  _discoverReqSeq++;
}

function fmtDiscoverUpdated(epochSec) {
  if (epochSec === null || epochSec === undefined) return '';
  const ms = Number(epochSec) * 1000;
  if (!Number.isFinite(ms) || ms <= 0) return '';
  const diffSec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (diffSec < 60) return 'Updated just now';
  if (diffSec < 3600) return `Updated ${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86400) return `Updated ${Math.floor(diffSec / 3600)}h ago`;
  return 'Updated ' + new Date(ms).toLocaleString();
}

function updateDiscoverStatus(cache, extraNotice) {
  const statusEl = $('#discoverStatus');
  const btn = $('#discoverRefresh');
  const refreshing = !!(cache && cache.refreshing);
  if (btn) {
    btn.disabled = refreshing;
    btn.textContent = refreshing ? 'Refreshing…' : 'Refresh';
  }
  if (!statusEl) return;
  const parts = [];
  if (cache) {
    const upd = fmtDiscoverUpdated(cache.updated_at);
    if (upd) parts.push(escapeHtml(upd + (cache.stale && !refreshing ? ' (stale)' : '')));
    if (refreshing) parts.push('Refreshing in background…');
    if (cache.last_error) parts.push(`<span class="err">${escapeHtml(cache.last_error)}</span>`);
  }
  if (extraNotice) parts.push(`<span class="err">${escapeHtml(extraNotice)}</span>`);
  statusEl.innerHTML = parts.join(' · ');
}

function renderDiscoverSkeleton() {
  const cards = Array.from({ length: 6 }, () => '<div class="skel-card"></div>').join('');
  return `<div class="skel-row">${cards}</div><div class="skel-row">${cards}</div>`;
}

async function renderDiscover(forceRefresh = false) {
  stopDiscoverPolling();
  _discoverHasShelves = false;
  const app = $('#app');
  const d = state.discover;
  if (!state.settings) {
    try { state.settings = await api('/api/settings'); } catch (e) { state.settings = { sources: {} }; }
  }
  // Shelves exist for these catalogues only, and only the ones switched on are offered.
  const shelfSources = ['fullaudiobooks', 'goldenaudiobooks', 'librivox'].filter(k => (state.settings.sources || {})[k]);
  if (d.source !== 'all' && !shelfSources.includes(d.source)) d.source = 'all';
  const sourceChips = shelfSources.length > 1
    ? `<button class="chip ${d.source === 'all' ? 'on' : ''}" data-s="all">All catalogues</button>` +
      shelfSources.map(k => `<button class="chip ${d.source === k ? 'on' : ''}" data-s="${k}">${escapeHtml(SOURCE_NAMES[k])}</button>`).join('')
    : '';
  app.innerHTML = `
    <div class="discover-head">
      <div>
        <h1>Discover</h1>
        <p class="muted" style="margin:0">Popular books, new releases and genres from the catalogues you have switched on.</p>
        <div id="discoverStatus" class="status-line"></div>
      </div>
      <div class="discover-actions">
        <button type="button" class="btn secondary" id="discoverRefresh" aria-label="Refresh Discover" style="padding:8px 14px;font-size:0.82rem">Refresh</button>
      </div>
    </div>
    <div class="discover-tabs" id="discoverTabs">
      <button class="dtab ${d.view === 'overview' ? 'on' : ''}" data-view="overview">Featured</button>
      <button class="dtab ${d.view === 'popular' ? 'on' : ''}" data-view="popular">Most Popular</button>
      <button class="dtab ${d.view === 'new' ? 'on' : ''}" data-view="new">New Releases</button>
      <button class="dtab ${d.view === 'genre' ? 'on' : ''}" data-view="genre">Genres</button>
    </div>
    <div class="chips" id="discoverSources">${sourceChips}</div>
    <div id="discoverGenres" class="genre-bar" style="${d.view === 'genre' ? '' : 'display:none'}"></div>
    <div id="discoverContent">${renderDiscoverSkeleton()}</div>`;

  $('#discoverRefresh').onclick = () => triggerDiscoverRefresh();
  $$('#discoverTabs .dtab').forEach(btn => btn.onclick = () => {
    state.discover.view = btn.dataset.view;
    renderDiscover(false);
  });
  $$('#discoverSources .chip').forEach(btn => btn.onclick = () => {
    state.discover.source = btn.dataset.s;
    renderDiscover(false);
  });

  const seq = _discoverReqSeq;
  if (d.view === 'genre') {
    loadDiscoverGenres(seq, forceRefresh);
  }
  loadDiscoverShelves(seq, forceRefresh, { keepExisting: false });
}

function triggerDiscoverRefresh() {
  stopDiscoverPolling();
  const seq = _discoverReqSeq;
  const d = state.discover;
  if (d.view === 'genre') {
    loadDiscoverGenres(seq, true);
  }
  loadDiscoverShelves(seq, true, { keepExisting: true });
}

async function loadDiscoverGenres(seq, forceRefresh = false) {
  const bar = $('#discoverGenres');
  if (!bar) return;
  const d = state.discover;
  if (!bar.children.length) bar.innerHTML = '<span class="hint" style="margin:0">Loading genres…</span>';
  try {
    const j = await api(`/api/discover/genres?source=${encodeURIComponent(d.source)}${forceRefresh ? '&refresh=1' : ''}`);
    if (seq !== _discoverReqSeq || !$('#discoverGenres')) return;
    const genres = j.genres || [];
    if (!genres.length) { bar.innerHTML = ''; return; }
    let genreChanged = false;
    if (!genres.some(g => g.name.toLowerCase() === (d.genre || '').toLowerCase())) {
      d.genre = genres[0].name;
      genreChanged = true;
    }
    bar.innerHTML = genres.map(g => {
      const on = g.name.toLowerCase() === (d.genre || '').toLowerCase();
      const cnt = g.count ? `<span class="cnt">${escapeHtml(String(g.count))}</span>` : '';
      return `<button class="genre-chip ${on ? 'on' : ''}" data-genre="${escapeHtml(g.name)}">${escapeHtml(g.name)}${cnt}</button>`;
    }).join('');
    if (genreChanged) {
      stopDiscoverPolling();
      _discoverHasShelves = false;
      const nextSeq = _discoverReqSeq;
      $('#discoverContent').innerHTML = renderDiscoverSkeleton();
      loadDiscoverShelves(nextSeq, false, { keepExisting: false });
    }
    $$('#discoverGenres .genre-chip').forEach(ch => ch.onclick = () => {
      state.discover.genre = ch.dataset.genre;
      $$('#discoverGenres .genre-chip').forEach(x => x.classList.toggle('on', x === ch));
      stopDiscoverPolling();
      _discoverHasShelves = false;
      const nextSeq = _discoverReqSeq;
      $('#discoverContent').innerHTML = renderDiscoverSkeleton();
      loadDiscoverShelves(nextSeq, false, { keepExisting: false });
    });
  } catch (e) {
    if (seq === _discoverReqSeq && $('#discoverGenres')) {
      bar.innerHTML = `<span class="hint" style="margin:0;color:var(--red)">Genres unavailable: ${escapeHtml(e.message)}</span>`;
    }
  }
}

function renderDiscoverShelvesBody(j, d) {
  const el = $('#discoverContent');
  if (!el) return;
  const shelves = j.shelves || [];
  const errs = j.errors || {};
  const errKeys = Object.keys(errs);
  const errHtml = errKeys.length
    ? `<div class="hint" style="margin-bottom:10px;color:var(--red)">${errKeys.map(k => `${escapeHtml(sourceLabel(k))}: ${escapeHtml(errs[k])}`).join(' · ')}</div>`
    : '';
  const cache = j.cache || null;

  if (!shelves.length) {
    if (cache && cache.refreshing) {
      if (!_discoverHasShelves) {
        el.innerHTML = `${errHtml}${renderDiscoverSkeleton()}`;
      }
      return;
    }
    if (_discoverHasShelves && (errKeys.length || (cache && cache.last_error))) {
      return;
    }
    _discoverHasShelves = false;
    el.innerHTML = `${errHtml}<div class="empty"><p>${cache && cache.last_error ? 'Could not refresh Discover right now.' : 'No books found for this view.'}</p><p class="hint">Try Refresh, another genre or provider, or enable more sources in Settings.</p></div>`;
    return;
  }

  _discoverHasShelves = true;
  const useRails = (d.view === 'overview');
  const htmlParts = shelves.map(sh => {
    const moreBtn = useRails
      ? `<button class="shelf-more" data-more-view="${escapeHtml(sh.view === 'trending' ? 'popular' : sh.view)}" data-more-source="${escapeHtml(sh.source)}">See all →</button>`
      : '';
    const cardsHtml = sh.books.map(bookCard).join('');
    const bodyHtml = useRails
      ? `<div class="rail-wrap">
           <button class="rail-btn prev" type="button" aria-label="Scroll left">‹</button>
           <div class="rail">${cardsHtml}</div>
           <button class="rail-btn next" type="button" aria-label="Scroll right">›</button>
         </div>`
      : `<div class="grid">${cardsHtml}</div>`;
    return `<section class="shelf">
      <div class="shelf-head">
        <div>
          <div class="shelf-title-row">
            <h2>${escapeHtml(sh.title)}</h2>
            <span class="source-tag ${escapeHtml(sh.source)}">${escapeHtml(sourceLabel(sh.source))}</span>
          </div>
          ${sh.subtitle ? `<div class="shelf-sub">${escapeHtml(sh.subtitle)}</div>` : ''}
        </div>
        ${moreBtn}
      </div>
      ${bodyHtml}
    </section>`;
  });

  const ircNote = j.irc_enabled && d.source === 'all'
    ? '<div class="hint" style="margin-top:28px">Note: IRC is search-only and does not publish popularity or genre feeds — use the Search tab to query IRC bots.</div>'
    : '';

  el.innerHTML = errHtml + htmlParts.join('') + ircNote;
  $$('#discoverContent .card').forEach(c => c.onclick = () => openBook(c.dataset.source, c.dataset.id));
  $$('#discoverContent .shelf-more').forEach(btn => btn.onclick = () => {
    state.discover.view = btn.dataset.moreView || 'popular';
    state.discover.source = btn.dataset.moreSource || 'all';
    renderDiscover(false);
    window.scrollTo({ top: 0, behavior: 'smooth' });
  });
  $$('#discoverContent .rail-wrap').forEach(wrap => {
    const rail = $('.rail', wrap);
    const prev = $('.rail-btn.prev', wrap);
    const next = $('.rail-btn.next', wrap);
    if (prev) prev.onclick = () => rail.scrollBy({ left: -540, behavior: 'smooth' });
    if (next) next.onclick = () => rail.scrollBy({ left: 540, behavior: 'smooth' });
  });
}

async function loadDiscoverShelves(seq, forceRefresh = false, opts = {}) {
  const el = $('#discoverContent');
  if (!el) return;
  const d = { view: state.discover.view, source: state.discover.source, genre: state.discover.genre };
  const buildQs = (withRefresh) => {
    const qs = new URLSearchParams({ view: d.view, source: d.source });
    if (d.view === 'genre' && d.genre) qs.set('genre', d.genre);
    if (withRefresh) qs.set('refresh', '1');
    return qs.toString();
  };
  if (forceRefresh) {
    const btn = $('#discoverRefresh');
    if (btn) { btn.disabled = true; btn.textContent = 'Refreshing…'; }
  }
  const deadline = Date.now() + 120000;

  const fetchOnce = async (withRefresh) => {
    try {
      const j = await api('/api/discover?' + buildQs(withRefresh));
      if (seq !== _discoverReqSeq || !$('#discoverContent')) return;
      const cache = j.cache || null;
      renderDiscoverShelvesBody(j, d);
      updateDiscoverStatus(cache, '');
      // Legacy servers omit cache metadata: complete immediately without polling.
      if (cache && cache.refreshing) {
        if (Date.now() >= deadline) {
          updateDiscoverStatus({ ...cache, refreshing: false }, 'Refresh is still running in the background; try Refresh again shortly.');
          return;
        }
        _discoverPollTimer = setTimeout(() => fetchOnce(false), 2000);
      }
    } catch (e) {
      if (seq !== _discoverReqSeq || !$('#discoverContent')) return;
      if (_discoverHasShelves || opts.keepExisting) {
        updateDiscoverStatus(null, 'Refresh failed: ' + e.message);
      } else {
        updateDiscoverStatus(null, 'Discover failed: ' + e.message);
        el.innerHTML = `<div class="empty"><p>Discover failed: ${escapeHtml(e.message)}</p></div>`;
      }
    }
  };

  fetchOnce(!!forceRefresh);
}

async function openBook(source, id) {
  id = String(id);
  const backdrop = $('#modalBackdrop'), modal = $('#modal');
  backdrop.classList.add('open');
  modal.innerHTML = '<div class="hint">Loading…</div>';
  try {
    const b = await api(`/api/book?source=${encodeURIComponent(source)}&id=${encodeURIComponent(id)}`);
    if (!b) throw new Error('Book not found');
    state.currentBook = b;
    const cover = b.cover_url ? `<img src="${escapeHtml(coverSrc(b.cover_url))}" alt="">` : `<div style="width:130px;aspect-ratio:2/3;background:var(--surface-2);border-radius:8px;display:flex;align-items:center;justify-content:center;font-size:2rem;color:var(--muted);flex-shrink:0">♪</div>`;
    const meta = [
      b.author && `<span><b>Author</b><br>${escapeHtml(b.author)}</span>`,
      b.narrator && `<span><b>Narrator</b><br>${escapeHtml(b.narrator)}</span>`,
      b.duration_sec && `<span><b>Duration</b><br>${b.duration_estimated ? '~' : ''}${fmtDuration(b.duration_sec)}</span>`,
      b.language && `<span><b>Language</b><br>${escapeHtml(b.language)}</span>`,
      b.chapter_urls && b.chapter_urls.length ? `<span><b>Chapters</b><br>${b.chapter_urls.length}</span>` : ''
    ].filter(Boolean).join('');
    modal.innerHTML = `
      <div class="cover-row">
        ${cover}
        <div>
          <h2>${escapeHtml(b.title)}</h2>
          <div style="margin-bottom:8px"><span class="source-tag ${escapeHtml(b.source)}">${escapeHtml(sourceLabel(b.source))}</span></div>
          ${b.description ? `<p style="max-height:180px;overflow:auto">${escapeHtml(b.description)}</p>` : ''}
        </div>
      </div>
      <div class="meta">${meta}</div>
      <div style="display:flex;gap:10px;margin-top:10px">
        <button class="btn" id="dlBtn">Download</button>
        ${!(b.audio_url || '').startsWith('http') ? '' : `<a class="btn secondary" href="${escapeHtml(b.source === 'fullaudiobooks' ? streamUrl(b.source_id) : (b.source === 'audiobookbay' || b.source === 'irc' || b.source === 'limetorrents' ? (b.audio_url || '') : (b.chapter_urls && b.chapter_urls[0] ? ((b.source === 'audioblive' || b.source === 'goldenaudiobooks') ? proxyUrl(b.chapter_urls[0]) : b.chapter_urls[0]) : '')))}" target="_blank">${b.source === 'irc' ? 'Open source' : (b.source === 'audiobookbay' || b.source === 'limetorrents' ? 'Open details' : 'Open audio')}</a>`}
        <button class="btn ghost" id="closeModal">Close</button>
      </div>`;
    $('#dlBtn').onclick = async () => {
      $('#dlBtn').disabled = true; $('#dlBtn').textContent = 'Downloading…';
      try {
        const r = await api('/api/downloads', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({source: b.source, source_id: b.source_id, title: b.title, author: b.author, narrator: b.narrator || '', duration_sec: b.duration_sec, language: b.language || 'English', cover_url: b.cover_url || '', audio_url: b.audio_url || '', chapter_urls: b.chapter_urls || [] })});
        toast(`Queued: ${b.title}`);
        backdrop.classList.remove('open');
      } catch (e) { toast('Failed: ' + e.message); $('#dlBtn').disabled = false; $('#dlBtn').textContent = 'Download'; }
    };
    $('#closeModal').onclick = () => backdrop.classList.remove('open');
  } catch (e) { modal.innerHTML = `<p>Failed to load book: ${escapeHtml(e.message)}</p><button class="btn" onclick="document.getElementById('modalBackdrop').classList.remove('open')">Close</button>`; }
}
$('#modalBackdrop').addEventListener('click', e => { if (e.target.id === 'modalBackdrop') e.currentTarget.classList.remove('open'); });

// ---------- downloads ----------
async function renderDownloads() {
  const app = $('#app');
  app.innerHTML = '<h1>Downloads</h1><p class="muted">Books queued or finished.</p><div id="dlList" class="list"><div class="hint">Loading…</div></div>';
  lastListFingerprint = null;
  let j;
  try { j = await api('/api/downloads'); } catch (e) { $('#dlList').innerHTML = '<p class="muted">Failed to load downloads.</p>'; return; }
  state.downloads = j.downloads || [];
  renderDownloadsList();
}

let lastListFingerprint = null;
function renderDownloadsList() {
  const el = $('#dlList'); if (!el) return;
  const items = state.downloads;
  const fingerprint = JSON.stringify(items.map(d => [d.id, d.status, d.detail, d.progress_pct, d.size_bytes, d.path ? 1 : 0, d.error || '', d.error_code || '', d.error_hint || '', d.error_diagnostic || '']));
  if (fingerprint === lastListFingerprint) return;
  lastListFingerprint = fingerprint;
  if (!items.length) { el.innerHTML = `<div class="empty"><img src="/logo.svg" alt=""><h2>No downloads yet</h2><p class="muted">Search a book and download it.</p></div>`; return; }
  el.innerHTML = items.map(d => {
    const ago = d.created_at ? new Date(d.created_at.replace(' ','T')).toLocaleString() : '';
    const isActive = ['queued', 'downloading', 'converting'].includes(d.status);
    const isCancelled = d.status === 'cancelled';
    const statusLabel = isCancelled ? 'Cancelled' : d.status;
    const bar = d.progress_pct != null && d.status !== 'done' && !isCancelled ? `<div class="bar ${d.status === 'converting' ? 'converting' : ''}"><div style="width:${d.progress_pct}%"></div></div>` : '';
    return `<div class="dl-row">
      ${d.cover_url ? `<img src="${escapeHtml(coverSrc(d.cover_url))}" alt="">` : `<div style="width:44px;height:60px;background:var(--surface-2);border-radius:5px;flex-shrink:0"></div>`}
      <div style="min-width:0">
        <div class="t">${escapeHtml(d.title)}</div>
        <div class="a">${escapeHtml(d.author)}${d.narrator ? ' · ' + escapeHtml(d.narrator) : ''}</div>
        <div class="a">${ago}${d.size_bytes ? ' · ' + fmtBytes(d.size_bytes) : ''}${d.detail && d.detail !== 'Done' && d.detail !== 'Cancelled' ? ' · ' + escapeHtml(d.detail) : ''}</div>
        ${bar}
        ${d.error ? `<div class="a" style="color:var(--red)">${escapeHtml(d.error)}</div>` : ''}
        ${d.status === 'failed' && d.error_hint ? `<div class="a">${escapeHtml(d.error_hint)}</div>` : ''}
        ${d.status === 'failed' && d.error_diagnostic ? `<details class="a"><summary>Technical details (${escapeHtml(d.error_code || 'download_failed')})</summary><div style="overflow-wrap:anywhere">${escapeHtml(d.error_diagnostic)}</div></details>` : ''}
        ${d.status === 'done' && d.path ? (d.format === 'm4b' || d.format === 'mp3' ? `<audio controls style="margin-top:8px;height:34px" src="/api/downloads/${escapeHtml(d.id)}/play" preload="none"></audio>` : `<a class="btn secondary" style="margin-top:8px;padding:6px 12px;font-size:0.8rem;display:inline-block" href="/api/downloads/${escapeHtml(d.id)}/play" target="_blank">Open file</a>`) : ''}
      </div>
      <div class="right">
        <span class="badge ${escapeHtml(d.status)}">${escapeHtml(statusLabel)}</span>
        ${isActive ? `<div style="margin-top:6px"><button class="btn secondary" data-cancel="${escapeHtml(d.id)}" style="padding:5px 10px;font-size:0.75rem">Cancel</button></div>` : ''}
        ${!isActive && d.status !== 'done' ? `<div style="margin-top:6px"><button class="btn secondary" data-retry="${escapeHtml(d.id)}" style="padding:5px 10px;font-size:0.75rem">Retry</button></div>` : ''}
        <div style="margin-top:6px"><button class="btn ghost" data-del="${escapeHtml(d.id)}" data-del-mode="${isCancelled ? 'remove' : 'delete'}" style="padding:5px 10px;font-size:0.75rem">${isCancelled ? 'Remove' : 'Delete'}</button></div>
      </div>
    </div>`;
  }).join('');
  $$('[data-cancel]').forEach(b => b.onclick = async () => {
    if (!confirm('Cancel this download? Partial files are discarded.')) return;
    b.disabled = true;
    try {
      await api(`/api/downloads/${b.dataset.cancel}/cancel`, {method:'POST'});
      toast('Cancelled');
      const j = await api('/api/downloads');
      state.downloads = j.downloads || [];
      renderDownloadsList();
    } catch (e) {
      b.disabled = false;
      toast('Failed: ' + e.message);
      try { const j = await api('/api/downloads'); state.downloads = j.downloads || []; renderDownloadsList(); } catch (_) {}
    }
  });
  $$('[data-retry]').forEach(b => b.onclick = async () => {
    try {
      await api(`/api/downloads/${b.dataset.retry}/retry`, {method:'POST'});
      toast('Queued');
      const j = await api('/api/downloads');
      state.downloads = j.downloads || [];
      renderDownloadsList();
    } catch (e) { toast('Failed: ' + e.message); }
  });
  $$('[data-del]').forEach(b => b.onclick = async () => {
    const promptMsg = b.dataset.delMode === 'remove' ? 'Remove this cancelled download from the queue?' : 'Delete this download (and its file)?';
    if (!confirm(promptMsg)) return;
    try { await api(`/api/downloads/${b.dataset.del}`, {method:'DELETE'}); state.downloads = state.downloads.filter(d => d.id !== b.dataset.del); renderDownloadsList(); } catch (e) { toast('Failed: ' + e.message); }
  });
}

// poll downloads while the downloads page is open (without re-rendering the page)
setInterval(async () => {
  if (!location.hash.includes('/downloads')) return;
  if (!$('#dlList')) return;
  try {
    const j = await api('/api/downloads');
    state.downloads = j.downloads || [];
    renderDownloadsList();
  } catch (e) {}
}, 3000);

// ---------- settings ----------
async function renderSettings() {
  const app = $('#app');
  app.innerHTML = '<h1>Settings</h1><p class="muted">Choose where your audiobooks go, which catalogues to search and how Reverb connects to Audiobookshelf.</p><div id="settingsBody"><div class="hint">Loading…</div></div>';
  let s;
  try { s = await api('/api/settings'); } catch (e) { $('#settingsBody').innerHTML = '<p class="muted">Failed to load settings.</p>'; return; }
  state.settings = s;
  $('#settingsBody').innerHTML = `
    <div class="form-group">
      <h3>Library</h3>
      <label for="libPath">Library folder</label>
      <input type="text" id="libPath" value="${escapeHtml(s.libraryPath)}">
      <label for="libNote">Where books are saved. Should be the folder Audiobookshelf watches.</label>
      <div class="hint">Default: <code>${escapeHtml(s.defaultLibrary || '')}</code></div>
    </div>
    <div class="form-group">
      <h3>Format</h3>
      <div class="radio-row">
        <label class="${s.format === 'mp3' ? 'on' : ''}" data-fmt="mp3">MP3</label>
        <label class="${s.format === 'm4b' ? 'on' : ''}" data-fmt="m4b">M4B</label>
      </div>
      <div class="hint">M4B adds metadata + cover art via ffmpeg. MP3 is fastest.</div>
    </div>
    <div class="form-group">
      <h3>Sources</h3>
      <div class="toggle-row" style="margin:10px 0">
        <div class="toggle ${s.sources.fullaudiobooks ? 'on' : ''}" data-src="fullaudiobooks"><div class="knob"></div></div>
        <span>Full Audiobooks</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.goldenaudiobooks !== false ? 'on' : ''}" data-src="goldenaudiobooks"><div class="knob"></div></div>
        <span>Golden Audiobooks</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.librivox ? 'on' : ''}" data-src="librivox"><div class="knob"></div></div>
        <span>LibriVox</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.irc ? 'on' : ''}" data-src="irc"><div class="knob"></div></div>
        <span>IRC</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.knaben !== false ? 'on' : ''}" data-src="knaben"><div class="knob"></div></div>
        <span>Knaben</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.limetorrents !== false ? 'on' : ''}" data-src="limetorrents"><div class="knob"></div></div>
        <span>LimeTorrents</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.audiobookbay !== false ? 'on' : ''}" data-src="audiobookbay"><div class="knob"></div></div>
        <span>AudioBook Bay</span>
      </div>
      <div class="toggle-row">
        <div class="toggle ${s.sources.piratebay !== false ? 'on' : ''}" data-src="piratebay"><div class="knob"></div></div>
        <span>The Pirate Bay</span>
      </div>
    </div>
    <div class="form-group">
      <h3>Torrent indexers (native + built-in aria2)</h3>
      <div style="display:flex;gap:10px;margin-bottom:8px">
        <div style="flex:1">
          <label for="idxSeeds">Min seeders (Knaben, LimeTorrents)</label>
          <input type="text" id="idxSeeds" value="${escapeHtml((s.indexers && s.indexers.minSeeders) ?? 0)}" placeholder="0">
        </div>
      </div>
      <div class="hint">All indexers are searched natively by Reverb — no external proxy. Downloads via built-in <code>aria2c</code> with <b>no seeding</b> (deleted immediately after moving audio into your library). You can also paste any <code>magnet:?</code> link directly in Search.</div>
    </div>
    <div class="form-group">
      <h3>TorBox (optional)</h3>
      <div class="toggle-row" style="margin:10px 0">
        <div class="toggle ${(s.torbox && s.torbox.enabled) ? 'on' : ''}" id="tbEnabledToggle"><div class="knob"></div></div>
        <span>Download torrents through TorBox</span>
      </div>
      <label for="tbKey">API key</label>
      <input type="password" id="tbKey" value="" autocomplete="off" placeholder="${(s.torbox && s.torbox.apiKeySet) ? 'Saved. Leave blank to keep it.' : 'TorBox API key'}">
      <div style="display:flex;gap:10px;align-items:center;margin-top:8px">
        <button type="button" class="btn secondary" id="tbTest" style="padding:7px 14px;font-size:0.82rem">Test connection</button>
        <span id="tbTestResult" class="hint" style="margin:0"></span>
      </div>
      <label for="tbMode" style="margin-top:8px">When to use TorBox</label>
      <select id="tbMode">
        <option value="smart" ${(!s.torbox || s.torbox.mode === 'smart' || !s.torbox.mode) ? 'selected' : ''}>Cached torrents, and when aria2c fails (recommended)</option>
        <option value="cached" ${(s.torbox && s.torbox.mode === 'cached') ? 'selected' : ''}>Cached torrents only</option>
        <option value="always" ${(s.torbox && s.torbox.mode === 'always') ? 'selected' : ''}>Every torrent</option>
      </select>
      <div class="toggle-row" style="margin-top:10px">
        <div class="toggle ${(!s.torbox || s.torbox.removeAfter !== false) ? 'on' : ''}" id="tbRemoveToggle"><div class="knob"></div></div>
        <span>Remove the torrent from TorBox once the book is in your library</span>
      </div>
      <div class="toggle-row" style="margin-top:8px">
        <div class="toggle ${(!s.torbox || s.torbox.badge !== false) ? 'on' : ''}" id="tbBadgeToggle"><div class="knob"></div></div>
        <span>Mark search results that TorBox has cached</span>
      </div>
      <div class="hint">Optional. TorBox downloads the torrent on its servers and Reverb fetches only the audio files over HTTPS, so this server opens no torrent connections for those books. Cached torrents arrive straight away. TorBox allows 60 uncached torrents an hour per key, and your plan's size and download limits apply. The key is stored on this server only. Find it at torbox.app, Settings, API key.</div>
    </div>
    <div class="form-group">
      <h3>IRC</h3>
      <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px">
        <button type="button" class="btn secondary" id="presetIrchighway" style="padding:6px 12px;font-size:0.8rem">Preset: IRCHighway (#ebooks)</button>
        <button type="button" class="btn secondary" id="presetUndernet" style="padding:6px 12px;font-size:0.8rem">Preset: Undernet (#bookz)</button>
      </div>
      <label for="ircHost">Server host</label>
      <input type="text" id="ircHost" value="${escapeHtml((s.irc && s.irc.host) || 'irc.irchighway.net')}">
      <div style="display:flex;gap:10px;margin-top:8px">
        <div style="flex:1">
          <label for="ircPort">Port</label>
          <input type="text" id="ircPort" value="${escapeHtml((s.irc && s.irc.port) || 6697)}">
        </div>
        <div style="flex:1">
          <label for="ircChannel">Channel</label>
          <input type="text" id="ircChannel" value="${escapeHtml((s.irc && s.irc.channel) || '#ebooks')}">
        </div>
      </div>
      <label for="ircNick" style="margin-top:8px">Nickname (optional — auto-generated if blank)</label>
      <input type="text" id="ircNick" value="${escapeHtml((s.irc && s.irc.nick) || '')}" placeholder="reverbXXXXX">
      <div class="toggle-row" style="margin-top:10px">
        <div class="toggle ${(s.irc && s.irc.tls) ? 'on' : ''}" id="ircTlsToggle"><div class="knob"></div></div>
        <span>Use TLS / SSL</span>
      </div>
      <div class="toggle-row" style="margin-top:8px">
        <div class="toggle ${(s.irc && s.irc.audioOnly !== false) ? 'on' : ''}" id="ircAudioOnlyToggle"><div class="knob"></div></div>
        <span>Audiobooks only (audio files + .zip/.rar/.7z &ge; 100 MB)</span>
      </div>
      <div class="hint">IRCHighway <code>#ebooks</code> indexes both audiobooks and ebooks. Undernet <code>#bookz</code> also has audiobooks.</div>
    </div>
    <div class="form-group">
      <h3>Audiobookshelf</h3>
      <div class="toggle-row" style="margin:10px 0">
        <div class="toggle ${(s.audiobookshelf && s.audiobookshelf.enabled !== false) ? 'on' : ''}" id="absEnabledToggle"><div class="knob"></div></div>
        <span>Auto-scan &amp; match new books in Audiobookshelf</span>
      </div>
      <label for="absUrl">Server URL</label>
      <input type="text" id="absUrl" value="${escapeHtml((s.audiobookshelf && s.audiobookshelf.url) || '')}" placeholder="http://192.168.1.20:13378">
      <label for="absKey" style="margin-top:8px">API Token</label>
      <input type="password" id="absKey" value="" autocomplete="off" placeholder="${(s.audiobookshelf && s.audiobookshelf.apiKeySet) ? 'Saved. Leave blank to keep it.' : 'Audiobookshelf API token'}">
      <div style="display:flex;gap:10px;align-items:center;margin-top:8px">
        <button type="button" class="btn secondary" id="absTest" style="padding:7px 14px;font-size:0.82rem">Test connection</button>
        <span id="absTestResult" class="hint" style="margin:0"></span>
      </div>
      <div style="display:flex;gap:10px;margin-top:8px">
        <div style="flex:1">
          <label for="absLib">Library ID (optional)</label>
          <input type="text" id="absLib" value="${escapeHtml((s.audiobookshelf && s.audiobookshelf.libraryId) || '')}" placeholder="Auto-detect">
        </div>
        <div style="flex:1">
          <label for="absProv">Metadata provider</label>
          <input type="text" id="absProv" value="${escapeHtml((s.audiobookshelf && s.audiobookshelf.provider) || 'audible')}" placeholder="audible">
        </div>
      </div>
      <div style="margin-top:10px">
        <button type="button" class="btn secondary" id="absMatchNow" style="padding:7px 14px;font-size:0.82rem">Match existing unmatched books now</button>
      </div>
      <div class="hint">Optional. With it, Reverb asks Audiobookshelf to pick up each finished book and match its details, and leaves books you already have out of Discover. In Audiobookshelf, create the token under Settings, Users, your user. The library folder above must be the same folder that Audiobookshelf library uses.</div>
    </div>
    <div class="form-group">
      <h3>Access keys</h3>
      <div class="hint" style="margin-top:0">Apps such as Yarn connect to this server with an access key. A key is shown once, when you create it.</div>
      <div id="keyList" style="margin:10px 0"></div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="text" id="keyName" placeholder="Name, e.g. My phone" style="flex:1">
        <button type="button" class="btn secondary" id="keyCreate" style="padding:7px 14px;font-size:0.82rem;white-space:nowrap">Create key</button>
      </div>
      <div id="keyNew" style="display:none;margin-top:10px;padding:10px 12px;border:1px solid var(--amber);border-radius:10px">
        <div style="font-size:0.82rem;margin-bottom:6px">Copy this key now. It will not be shown again.</div>
        <div style="display:flex;gap:8px;align-items:center">
          <code id="keyNewValue" style="flex:1;word-break:break-all;font-size:0.82rem"></code>
          <button type="button" class="btn secondary" id="keyCopy" style="padding:6px 12px;font-size:0.8rem">Copy</button>
        </div>
      </div>
      <div class="toggle-row" style="margin:14px 0 6px">
        <div class="toggle" id="keyRequireToggle"><div class="knob"></div></div>
        <span>Require an access key for this web page too</span>
      </div>
      <div class="hint">Off: this page works without a key on your network, and only apps need one. On: every request needs a key, including this page.</div>
    </div>
    <div class="form-group">
      <h3>Updates</h3>
      <div id="updatesBody"><div class="hint">Loading…</div></div>
    </div>
    <div class="form-group">
      <h3>Save</h3>
      <button class="btn" id="saveSettings">Save settings</button>
      <div class="hint">Version <b>${escapeHtml(s.version || '')}</b>. Reverb hosts no files. It searches the catalogues you switch on and saves to your own library. Only download books you have the right to download. Provided as is, without warranty.</div>
    </div>`;
  async function loadKeys() {
    let data;
    try { data = await api('/api/keys'); } catch (e) { $('#keyList').innerHTML = '<div class="hint">Could not load keys: ' + escapeHtml(e.message) + '</div>'; return; }
    $('#keyRequireToggle').classList.toggle('on', !!data.requireKey);
    $('#keyList').innerHTML = data.keys.length ? data.keys.map(k => `
      <div style="display:flex;gap:10px;align-items:center;padding:8px 0;border-bottom:1px solid var(--border)">
        <div style="flex:1;min-width:0">
          <div style="font-weight:600">${escapeHtml(k.name)}</div>
          <div class="hint" style="margin:2px 0 0">${escapeHtml(k.prefix)}… · created ${escapeHtml((k.created_at || '').replace('T', ' ').slice(0, 16))} · ${k.last_used_at ? 'last used ' + escapeHtml(k.last_used_at.replace('T', ' ').slice(0, 16)) : 'never used'}</div>
        </div>
        <button type="button" class="btn secondary" data-revoke="${escapeHtml(k.id)}" data-name="${escapeHtml(k.name)}" style="padding:6px 12px;font-size:0.8rem">Revoke</button>
      </div>`).join('') : '<div class="hint">No keys yet.</div>';
    $$('#keyList [data-revoke]').forEach(b => b.onclick = async () => {
      if (!confirm('Revoke "' + b.dataset.name + '"? Apps using it will stop working.')) return;
      try { await api('/api/keys/' + b.dataset.revoke, { method: 'DELETE' }); toast('Key revoked'); } catch (e) { toast(e.message); }
      loadKeys();
    });
  }
  loadKeys();
  renderUpdatesCard(s);
  if (!state.update) checkForUpdates().then(() => renderUpdatesCard(s));
  $('#keyCreate').onclick = async () => {
    try {
      const k = await api('/api/keys', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ name: $('#keyName').value }) });
      $('#keyNewValue').textContent = k.key; $('#keyNew').style.display = 'block'; $('#keyName').value = '';
      if (!authKey()) setAuthKey(k.key);
      loadKeys();
    } catch (e) { toast('Could not create key: ' + e.message); }
  };
  $('#keyCopy').onclick = async () => {
    try { await navigator.clipboard.writeText($('#keyNewValue').textContent); toast('Key copied'); }
    catch (e) { toast('Select the key and copy it by hand'); }
  };
  $('#keyRequireToggle').onclick = async () => {
    const want = !$('#keyRequireToggle').classList.contains('on');
    try {
      const r = await api('/api/auth', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ requireKey: want }) });
      $('#keyRequireToggle').classList.toggle('on', !!r.requireKey);
      toast(r.requireKey ? 'Access key now required everywhere' : 'This page no longer needs a key');
    } catch (e) { toast(e.message); }
  };
  let fmt = s.format;
  let libPath = s.libraryPath;
  let sources = { ...s.sources };
  let ircCfg = { host: 'irc.irchighway.net', port: 6697, tls: true, channel: '#ebooks', nick: '', audioOnly: true, ...(s.irc || {}) };
  let indexerCfg = { minSeeders: (s.indexers && s.indexers.minSeeders) || 0 };
  let absCfg = { enabled: true, url: '', libraryId: '', provider: 'audible', ...(s.audiobookshelf || {}), apiKey: '' };
  delete absCfg.apiKeySet;
  let tbCfg = { enabled: false, mode: 'smart', removeAfter: true, badge: true, ...(s.torbox || {}), apiKey: '' };
  delete tbCfg.apiKeySet;
  $('#tbEnabledToggle').onclick = () => { tbCfg.enabled = !tbCfg.enabled; $('#tbEnabledToggle').classList.toggle('on', tbCfg.enabled); };
  $('#tbRemoveToggle').onclick = () => { tbCfg.removeAfter = !tbCfg.removeAfter; $('#tbRemoveToggle').classList.toggle('on', tbCfg.removeAfter); };
  $('#tbBadgeToggle').onclick = () => { tbCfg.badge = !tbCfg.badge; $('#tbBadgeToggle').classList.toggle('on', tbCfg.badge); };
  $('#tbKey').addEventListener('input', e => tbCfg.apiKey = e.target.value.trim());
  $('#tbMode').addEventListener('change', e => tbCfg.mode = e.target.value);
  $('#tbTest').onclick = async () => {
    const out = $('#tbTestResult');
    out.textContent = 'Testing…';
    try {
      const r = await api('/api/torbox/test', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ apiKey: tbCfg.apiKey }) });
      out.textContent = r.ok ? ('Connected' + (r.email ? ' as ' + r.email : '') + '.') : (r.error || 'Could not connect.');
    } catch (e) { out.textContent = 'Test failed: ' + e.message; }
  };
  $$('.radio-row label').forEach(l => l.onclick = () => {
    fmt = l.dataset.fmt;
    $$('.radio-row label').forEach(x => x.classList.toggle('on', x === l));
  });
  $$('.toggle-row .toggle[data-src]').forEach(t => t.onclick = () => {
    sources[t.dataset.src] = !sources[t.dataset.src];
    t.classList.toggle('on', sources[t.dataset.src]);
  });
  $('#ircTlsToggle').onclick = () => {
    ircCfg.tls = !ircCfg.tls;
    $('#ircTlsToggle').classList.toggle('on', ircCfg.tls);
  };
  $('#ircAudioOnlyToggle').onclick = () => {
    ircCfg.audioOnly = !ircCfg.audioOnly;
    $('#ircAudioOnlyToggle').classList.toggle('on', ircCfg.audioOnly);
  };
  $('#absEnabledToggle').onclick = () => {
    absCfg.enabled = !absCfg.enabled;
    $('#absEnabledToggle').classList.toggle('on', absCfg.enabled);
  };
  const applyPreset = (host, port, tls, channel) => {
    ircCfg.host = host; ircCfg.port = port; ircCfg.tls = tls; ircCfg.channel = channel;
    $('#ircHost').value = host;
    $('#ircPort').value = String(port);
    $('#ircChannel').value = channel;
    $('#ircTlsToggle').classList.toggle('on', tls);
  };
  $('#presetIrchighway').onclick = () => applyPreset('irc.irchighway.net', 6697, true, '#ebooks');
  $('#presetUndernet').onclick = () => applyPreset('irc.undernet.org', 6667, false, '#bookz');
  $('#libPath').addEventListener('input', e => libPath = e.target.value);
  $('#ircHost').addEventListener('input', e => ircCfg.host = e.target.value.trim());
  $('#ircPort').addEventListener('input', e => ircCfg.port = parseInt(e.target.value, 10) || 6697);
  $('#ircChannel').addEventListener('input', e => ircCfg.channel = e.target.value.trim());
  $('#ircNick').addEventListener('input', e => ircCfg.nick = e.target.value.trim());
  $('#idxSeeds').addEventListener('input', e => indexerCfg.minSeeders = parseInt(e.target.value, 10) || 0);
  $('#absUrl').addEventListener('input', e => absCfg.url = e.target.value.trim());
  $('#absKey').addEventListener('input', e => absCfg.apiKey = e.target.value.trim());
  $('#absLib').addEventListener('input', e => absCfg.libraryId = e.target.value.trim());
  $('#absProv').addEventListener('input', e => absCfg.provider = e.target.value.trim() || 'audible');
  $('#absTest').onclick = async () => {
    const out = $('#absTestResult');
    out.textContent = 'Testing…';
    try {
      const r = await api('/api/audiobookshelf/test', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ url: absCfg.url, apiKey: absCfg.apiKey }) });
      if (!r.ok) { out.textContent = r.error || 'Could not connect.'; return; }
      const books = r.books || [];
      out.textContent = books.length ? ('Connected. Book libraries: ' + books.map(b => b.name).join(', ') + '.') : 'Connected, but that server has no book library.';
      if (books.length === 1 && !absCfg.libraryId) { absCfg.libraryId = books[0].id; $('#absLib').value = books[0].id; }
      else if (books.length > 1 && !absCfg.libraryId) { out.textContent += ' Leave Library ID blank to use the first one, or paste one: ' + books.map(b => b.name + ' = ' + b.id).join('; '); }
    } catch (e) { out.textContent = 'Test failed: ' + e.message; }
  };
  $('#absMatchNow').onclick = async () => {
    const btn = $('#absMatchNow');
    btn.disabled = true; btn.textContent = 'Matching…';
    try {
      const r = await api('/api/audiobookshelf/match-unmatched', { method: 'POST' });
      toast(`Matched ${r.matched} of ${r.checked} unmatched book(s)`);
    } catch (e) { toast('Match failed: ' + e.message); }
    btn.disabled = false; btn.textContent = 'Match existing unmatched books now';
  };
  $('#saveSettings').onclick = async () => {
    $('#saveSettings').disabled = true;
    try {
      await api('/api/settings', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ libraryPath: libPath, format: fmt, sources: sources, irc: ircCfg, indexers: indexerCfg, audiobookshelf: absCfg, torbox: tbCfg })});
      toast('Settings saved');
      if (tbCfg.apiKey) { tbCfg.apiKeySet = true; tbCfg.apiKey = ''; $('#tbKey').value = ''; $('#tbKey').placeholder = 'Saved. Leave blank to keep it.'; }
      state.settings = { ...s, libraryPath: libPath, format: fmt, sources, irc: ircCfg, indexers: indexerCfg, audiobookshelf: absCfg, torbox: tbCfg };
    } catch (e) { toast('Failed to save: ' + e.message); }
    $('#saveSettings').disabled = false;
  };
}

function escapeHtml(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

// ---------- updates ----------
function mdLite(md) {
  // Small, safe Markdown subset for GitHub release notes: headings, bullets, bold, code, links.
  const inline = t => escapeHtml(t)
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\\*\\*([^*]+)\\*\\*/g, '<b>$1</b>')
    .replace(/\\[([^\\]]+)\\]\\((https?:\\/\\/[^)\\s]+)\\)/g, (m, a, u) => `<a href="${u}" target="_blank" rel="noopener">${a}</a>`);
  const out = []; let list = false;
  for (const raw of String(md || '').replace(/\\r/g, '').split('\\n')) {
    const line = raw.trimEnd();
    const li = line.match(/^\\s*[-*]\\s+(.*)$/);
    if (!li && list) { out.push('</ul>'); list = false; }
    if (li) { if (!list) { out.push('<ul>'); list = true; } out.push('<li>' + inline(li[1]) + '</li>'); }
    else if (/^###\\s+/.test(line)) out.push('<h5>' + inline(line.replace(/^###\\s+/, '')) + '</h5>');
    else if (/^#{1,2}\\s+/.test(line)) out.push('<h4>' + inline(line.replace(/^#{1,2}\\s+/, '')) + '</h4>');
    else if (line.trim()) out.push('<p>' + inline(line) + '</p>');
  }
  if (list) out.push('</ul>');
  return out.join('');
}
function changelogHtml(rels) {
  return rels.map(r => `<div class="rel"><div class="rel-head"><b>${escapeHtml(r.name || ('v' + r.version))}</b>` +
    `<a href="${escapeHtml(r.url)}" target="_blank" rel="noopener">${escapeHtml((r.published_at || '').slice(0, 10))} · GitHub</a></div>` +
    (mdLite(r.notes) || '<p class="muted">No release notes.</p>') + '</div>').join('');
}
function skippedVersion() { try { return localStorage.getItem('reverbSkipVersion') || ''; } catch (e) { return ''; } }
async function installUpdate(info, version, force) {
  const modal = $('#modal'), backdrop = $('#modalBackdrop');
  let res;
  try {
    res = await api('/api/update/install', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ version, force: !!force }) });
  } catch (e) {
    if (/download\\(s\\) still running/.test(e.message) && confirm(e.message + '\\n\\nUpdate anyway?')) return installUpdate(info, version, true);
    toast('Update failed: ' + e.message); return;
  }
  modal.innerHTML = `<h2>Updating to ${escapeHtml(res.version)}</h2><p>Reverb is restarting. This page reloads when it is back.</p>`;
  backdrop.classList.add('open');
  const until = Date.now() + 120000;
  while (Date.now() < until) {
    await new Promise(r => setTimeout(r, 2500));
    try {
      const v = await fetch('/api/version', { cache: 'no-store' }).then(r => r.json());
      if (v.version === res.version) { location.reload(); return; }
    } catch (e) { /* still restarting */ }
  }
  modal.innerHTML = `<h2>Still restarting</h2><p>Reverb has not come back as ${escapeHtml(res.version)} after two minutes. Check its log, then reload this page. If the new version cannot start, Reverb goes back to ${escapeHtml(info.current)} on its next start.</p><button class="btn" onclick="location.reload()">Reload</button>`;
}
function showUpdatePrompt(info) {
  const modal = $('#modal'), backdrop = $('#modalBackdrop');
  const latest = info.releases[0];
  const can = info.install && info.install.supported;
  modal.innerHTML = `
    <h2>Reverb ${escapeHtml(latest.version)} is available</h2>
    <p class="muted" style="margin:4px 0 0">You have ${escapeHtml(info.current)}. ${info.releases.length > 1 ? info.releases.length + ' releases since then.' : ''}</p>
    <div class="changelog">${changelogHtml(info.releases)}</div>
    ${can ? '' : `<div class="hint">${escapeHtml(info.install.reason || 'In-app install is not available here.')} Update by pulling the new version instead.</div>`}
    ${info.install && info.install.in_container && can ? '<div class="hint">In Docker the update is saved in your config volume, so it survives a restart. Pulling or rebuilding a newer image replaces it.</div>' : ''}
    <div class="update-actions">
      ${can ? '<button class="btn" id="updNow">Update now</button>' : ''}
      <button class="btn secondary" id="updLater">Later</button>
      <button class="btn secondary" id="updSkip">Skip this version</button>
    </div>`;
  backdrop.classList.add('open');
  const close = () => backdrop.classList.remove('open');
  if (can) $('#updNow').onclick = () => installUpdate(info, latest.version);
  $('#updLater').onclick = () => { try { sessionStorage.setItem('reverbUpdateLater', latest.version); } catch (e) {} close(); };
  $('#updSkip').onclick = () => { try { localStorage.setItem('reverbSkipVersion', latest.version); } catch (e) {} close(); };
}
async function checkForUpdates(opts) {
  opts = opts || {};
  let info;
  try { info = await api('/api/update' + (opts.force ? '?force=1' : '')); } catch (e) { return null; }
  state.update = info;
  const link = $('#nav a[data-route="/settings"]');
  if (link) {
    const dot = link.querySelector('.update-dot');
    if (info.update_available && !dot) link.insertAdjacentHTML('beforeend', '<span class="update-dot" title="Update available"></span>');
    if (!info.update_available && dot) dot.remove();
  }
  if (!opts.prompt || !info.update_available) return info;
  const v = info.releases[0].version;
  let later = '';
  try { later = sessionStorage.getItem('reverbUpdateLater') || ''; } catch (e) {}
  if (opts.force || (skippedVersion() !== v && later !== v)) showUpdatePrompt(info);
  return info;
}
function renderUpdatesCard(s) {
  const box = $('#updatesBody');
  if (!box) return;
  const info = state.update;
  const on = !(s.updates && s.updates.check === false);
  let status = '<span class="muted">Not checked yet.</span>';
  if (info) {
    if (info.error) status = `<span class="muted">${escapeHtml(info.error)}</span>`;
    else if (info.update_available) status = `<b>${escapeHtml(info.latest)}</b> is available.`;
    else if (info.checked_at) status = `You are up to date (checked ${escapeHtml(info.checked_at.replace('T', ' ').slice(0, 16))}).`;
  }
  box.innerHTML = `
    <div class="toggle-row" style="margin:6px 0 10px">
      <div class="toggle ${on ? 'on' : ''}" id="updCheckToggle"><div class="knob"></div></div>
      <span>Check GitHub for new versions</span>
    </div>
    <div>Installed: <b>${escapeHtml(s.version || '')}</b>${info && info.override ? ' (installed in-app)' : ''}. ${status}</div>
    <div class="update-actions">
      <button class="btn secondary" id="updCheckNow">Check now</button>
      ${info && info.update_available ? `<button class="btn" id="updShow">See what's new in ${escapeHtml(info.latest)}</button>` : ''}
      ${info && info.override ? '<button class="btn secondary" id="updRollback">Roll back to the original version</button>' : ''}
    </div>
    <div class="hint">Reverb asks api.github.com for the releases of ${escapeHtml((info && info.repo) || 'rusty4444/reverb-downloader')} at most every 6 hours. It sends nothing about you or your library.</div>`;
  $('#updCheckToggle').onclick = async () => {
    const want = !$('#updCheckToggle').classList.contains('on');
    try {
      await api('/api/settings', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ updates: { check: want } }) });
      s.updates = { check: want }; toast(want ? 'Update checks on' : 'Update checks off');
      if (want) await checkForUpdates();
      renderUpdatesCard(s);
    } catch (e) { toast('Failed to save: ' + e.message); }
  };
  $('#updCheckNow').onclick = async () => {
    $('#updCheckNow').disabled = true;
    const r = await checkForUpdates({ force: true });
    if (!r) toast('Could not check for updates');
    else if (!r.update_available && !r.error) toast('You have the latest version');
    renderUpdatesCard(s);
    if (r && r.update_available) showUpdatePrompt(r);
  };
  if ($('#updShow')) $('#updShow').onclick = () => showUpdatePrompt(info);
  if ($('#updRollback')) $('#updRollback').onclick = async () => {
    if (!confirm('Remove the in-app update and restart on the version that came with this install?')) return;
    try {
      const r = await api('/api/update/rollback', { method: 'POST' });
      toast('Restarting on ' + r.version);
      setTimeout(() => location.reload(), 6000);
    } catch (e) { toast('Roll back failed: ' + e.message); }
  };
}

route();
checkForUpdates({ prompt: true });
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "Reverb/0.1"

    def log_message(self, *a):
        pass

    def _send_json(self, data, status=200, extra_headers=None):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, body, status=200):
        body = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_static(self, filename, content_type):
        p = STATIC_DIR / filename
        if not p.exists():
            self._send_json({"error": "Not found"}, 404)
            return
        body = p.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "public, max-age=3600")
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, status, data, ctype, headers=None):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _presented_key(self):
        h = self.headers.get("Authorization") or ""
        if h.lower().startswith("bearer "):
            return h[7:].strip()
        k = self.headers.get("X-Reverb-Key")
        if k:
            return k.strip()
        m = re.search(r"(?:^|;\s*)reverb_key=([^;]+)", self.headers.get("Cookie") or "")
        return urllib.parse.unquote(m.group(1)).strip() if m else ""

    def _gate(self, route):
        """Check the access key. Returns the route to serve, or None after answering 401/403.

        /api/client/* is the app-facing alias of /api/* and always needs a key.
        Everything else needs one only when "require a key" is switched on.
        """
        self._key_meta = None
        client = route.startswith("/api/client/")
        if client:
            route = "/api/" + route[len("/api/client/"):]
        if not route.startswith("/api/"):
            return route
        key = self._presented_key()
        if key:
            self._key_meta = check_access_key(key)
        if (client or (auth_required() and route != "/api/version")) and not self._key_meta:
            if key:
                time.sleep(0.4)
            self._send_json({"error": "Invalid access key" if key else "Access key required", "auth": "key"}, 401)
            return None
        if client and (route.startswith("/api/keys") or route.startswith("/api/audiobookshelf")
                       or route == "/api/torbox/test"
                       or route.startswith("/api/update/") or route in ("/api/settings", "/api/auth")):
            self._send_json({"error": "Not available to app keys"}, 403)
            return None
        return route

    def _search_owner_id(self):
        if self._key_meta and self._key_meta.get("id"):
            return "key:" + str(self._key_meta["id"])
        return "anon"

    def _read_body(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            return json.loads(raw.decode()) if raw else {}
        except Exception:
            return {}

    def do_GET(self):
        try:
            self._route_get()
        except Exception as e:
            logging.exception("GET error")
            try:
                self._send_json({"error": str(e)[:400]}, 500)
            except Exception:
                pass

    def _cross_site(self):
        """True for a browser request sent by another site's page.

        With "require a key" off (the default), any web page the user opens
        could otherwise POST a text/plain JSON body to this server, which
        needs no CORS preflight, and change settings or queue downloads.
        Non-browser clients send neither header and are not affected.
        """
        fetch_site = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
        if fetch_site:
            # Modern browsers always send this; it stays right behind a reverse
            # proxy that rewrites Host, so trust it when present.
            return fetch_site == "cross-site"
        origin = (self.headers.get("Origin") or "").strip()
        if not origin:
            return False
        if origin == "null":
            return True
        netloc = urllib.parse.urlparse(origin).netloc.lower()
        hosts = {(self.headers.get(h) or "").strip().lower() for h in ("Host", "X-Forwarded-Host")}
        return not netloc or netloc not in hosts

    def _refuse_cross_site(self):
        if self._cross_site():
            self._send_json({"error": "Cross-site request refused"}, 403)
            return True
        return False

    def do_POST(self):
        if self._refuse_cross_site():
            return
        try:
            self._route_post()
        except Exception as e:
            logging.exception("POST error")
            try:
                self._send_json({"error": str(e)[:400]}, 500)
            except Exception:
                pass

    def do_DELETE(self):
        if self._refuse_cross_site():
            return
        try:
            self._route_delete()
        except Exception as e:
            logging.exception("DELETE error")
            try:
                self._send_json({"error": str(e)[:400]}, 500)
            except Exception:
                pass

    def _route_get(self):
        url = urllib.parse.urlparse(self.path)
        route = self._gate(url.path)
        if route is None:
            return
        query = urllib.parse.parse_qs(url.query)
        get = lambda k, d="": (query.get(k, [d]) or [d])[0]

        if route == "/" or route == "/index.html":
            return self._send_html(HTML)
        if route == "/logo.svg":
            return self._send_static("logo.svg", "image/svg+xml")
        if route == "/favicon.svg":
            return self._send_static("logo.svg", "image/svg+xml")
        if route == "/api/version":
            return self._send_json({"name": APP_NAME, "version": APP_VERSION, "in_container": IN_CONTAINER,
                                    "auth_required": auth_required()})
        if route == "/api/info":
            return self._send_json(server_info(self._key_meta))
        if route == "/api/keys":
            return self._send_json({"keys": list_access_keys(), "requireKey": auth_required()})
        if route == "/api/library":
            try:
                limit = max(1, min(2000, int(get("limit", "500") or 500)))
            except ValueError:
                limit = 500
            return self._send_json(library_items(get("q"), limit, refresh=get("refresh") == "1"))
        if route == "/api/library/item":
            try:
                return self._send_json(library_item_detail(get("path")))
            except LibraryError as e:
                return self._send_json({"error": str(e)}, e.status)
        if route == "/api/settings":
            return self._send_json({**public_settings(), "defaultLibrary": DEFAULT_LIBRARY, "version": APP_VERSION, "in_container": IN_CONTAINER})
        if route == "/api/update":
            return self._send_json(check_for_update(force=get("force") in ("1", "true")))
        if route == "/api/search":
            q = get("q").strip()
            source = get("source", "all")
            if not q:
                return self._send_json({"books": []})
            books = []
            errors = {}
            s = get_settings()
            tasks = {}
            if (source in ("all", "fullaudiobooks")) and s["sources"]["fullaudiobooks"]:
                tasks["fullaudiobooks"] = lambda: search_fullaudiobooks(q, 20)
            if (source in ("all", "goldenaudiobooks")) and s["sources"].get("goldenaudiobooks", True):
                tasks["goldenaudiobooks"] = lambda: search_goldenaudiobooks(q, 20)
            if (source in ("all", "librivox")) and s["sources"].get("librivox"):
                tasks["librivox"] = lambda: search_librivox(q, 20)
            if (source in ("all", "irc")) and s["sources"].get("irc"):
                tasks["irc"] = lambda: search_irc(q, 25)
            if (source in ("all", "magnet")) and q.startswith("magnet:?"):
                tasks["magnet"] = lambda: search_magnet(q, 1)
            if (source in ("all", "knaben")) and s["sources"].get("knaben", True):
                tasks["knaben"] = lambda: search_knaben(q, 20)
            if (source in ("all", "limetorrents")) and s["sources"].get("limetorrents", True):
                tasks["limetorrents"] = lambda: search_limetorrents(q, 20)
            if (source in ("all", "audiobookbay")) and s["sources"].get("audiobookbay", True):
                tasks["audiobookbay"] = lambda: search_audiobookbay(q, 20)
            if (source in ("all", "piratebay")) and s["sources"].get("piratebay", True):
                tasks["piratebay"] = lambda: search_piratebay(q, 20)
            if tasks:
                with concurrent.futures.ThreadPoolExecutor(max_workers=len(tasks)) as pool:
                    futs = {pool.submit(fn): name for name, fn in tasks.items()}
                    for fut in concurrent.futures.as_completed(futs):
                        name = futs[fut]
                        try:
                            books += fut.result()
                        except Exception as e:
                            errors[name] = str(e)[:200]
            _order = {"fullaudiobooks": 0, "goldenaudiobooks": 1, "librivox": 2, "irc": 3, "knaben": 6, "limetorrents": 7, "audiobookbay": 10, "piratebay": 11, "magnet": 12}
            books = [b for b in books if is_audiobook_candidate(b)]
            books.sort(key=lambda b: (_order.get(b["source"], 9), b["title"].lower()))
            owned = owned_index()
            for b in books:
                b["in_library"] = is_owned(b, owned)
            tb = s.get("torbox") or {}
            return self._send_json({"books": books, "errors": errors,
                                    "torbox_badges": bool(tb.get("enabled") and tb.get("apiKey") and tb.get("badge", True))})
        m = re.match(r"^/api/search/jobs/([a-f0-9]{16,64})$", route)
        if m:
            snap = get_search_job(m.group(1), owner_id=self._search_owner_id())
            if not snap:
                return self._send_json({"error": "Not found"}, 404)
            return self._send_json(snap)
        if route == "/api/cover":
            src = get("src").strip()
            if not src or not src.startswith("http"):
                return self._send_json({"error": "src required"}, 400)
            try:
                body = _fetch_bytes(src, timeout=30)
                ctype = "image/jpeg"
                low = src.lower()
                if low.endswith(".png"):
                    ctype = "image/png"
                elif low.endswith(".webp"):
                    ctype = "image/webp"
                elif low.endswith(".svg"):
                    ctype = "image/svg+xml"
                elif low.endswith(".gif"):
                    ctype = "image/gif"
                return self._send_bytes(200, body, ctype, headers={"Cache-Control": "public, max-age=3600"})
            except Exception as e:
                return self._send_json({"error": str(e)[:200]}, 502)
        if route == "/api/discover":
            view = get("view", "overview").strip().lower() or "overview"
            if view not in ("overview", "popular", "new", "trending", "genre"):
                view = "overview"
            source = get("source", "all").strip().lower() or "all"
            genre = get("genre", "").strip()
            refresh = get("refresh", "") in ("1", "true", "yes")
            lim_raw = get("limit", "").strip()
            limit = int(lim_raw) if lim_raw.isdigit() else None
            if limit is not None:
                limit = max(4, min(48, limit))
            return self._send_json(
                get_discover_response(view=view, source=source, genre=genre, limit=limit, refresh=refresh,
                                      show_owned=get("owned", "") == "show")
            )
        if route == "/api/discover/genres":
            source = get("source", "all").strip().lower() or "all"
            refresh = get("refresh", "") in ("1", "true", "yes")
            return self._send_json({"source": source, "genres": get_discover_genres(source=source, refresh=refresh)})
        if route == "/api/browse":
            shelf = get("shelf", "bestsellers")
            try:
                data = http_get_json("https://audiob.live/api/catalog?shelf=%s" % urllib.parse.quote(shelf))
                books = []
                for b in data.get("books", []):
                    books.append({
                        "source": "audioblive",
                        "source_id": str(b.get("id")),
                        "title": b.get("title"),
                        "author": b.get("creator") or "Unknown Author",
                        "narrator": "",
                        "duration_sec": None,
                        "cover_url": b.get("cover", ""),
                        "audio_url": "",
                        "chapter_urls": [],
                        "language": "English",
                        "category": shelf,
                        "description": "",
                    })
                return self._send_json({"books": [b for b in books if is_audiobook_candidate(b)], "shelf": shelf})
            except Exception as e:
                return self._send_json({"error": str(e)[:200], "books": []}, 502)
        if route == "/api/book":
            source = get("source")
            id = get("id")
            if not source or not id:
                return self._send_json({"error": "source and id required"}, 400)
            try:
                b = find_book_record(source, id)
            except LibraryError as e:
                return self._send_json({"error": str(e)}, e.status)
            if not b:
                return self._send_json({"error": "Book not found"}, 404)
            return self._send_json(b)
        if route == "/api/downloads":
            return self._send_json({"downloads": list_downloads(100)})
        m = re.match(r"^/api/downloads/([a-z0-9]{6,32})$", route)
        if m:
            d = get_download(m.group(1))
            if not d:
                return self._send_json({"error": "Not found"}, 404)
            return self._send_json(d)
        m = re.match(r"^/api/downloads/([a-z0-9]{6,32})/play$", route)
        if m:
            return self._stream_download(m.group(1))
        return self._send_json({"error": "Not found"}, 404)

    def _route_post(self):
        url = urllib.parse.urlparse(self.path)
        route = self._gate(url.path)
        if route is None:
            return

        if route == "/api/search/jobs":
            body = self._read_body()
            if not isinstance(body, dict):
                return self._send_json({"error": "Invalid JSON body"}, 400)
            q = body.get("q")
            source = body.get("source", "all")
            if not isinstance(q, str) or not q.strip():
                return self._send_json({"error": "Query required"}, 400)
            if source is not None and not isinstance(source, str):
                source = str(source)
            try:
                snap = create_search_job(q, source or "all", owner_id=self._search_owner_id())
            except SearchJobError as e:
                extra = {"Retry-After": str(e.retry_after)} if e.retry_after else None
                return self._send_json({"error": str(e)}, e.status, extra_headers=extra)
            return self._send_json(snap, status=202)
        if route == "/api/search":
            # also support POST with {query, source}
            body = self._read_body()
            q = (body.get("q") or "").strip()
            source = body.get("source", "all")
            if not q:
                return self._send_json({"books": []})
            books = []
            s = get_settings()
            if (source in ("all", "fullaudiobooks")) and s["sources"]["fullaudiobooks"]:
                try:
                    books += search_fullaudiobooks(q, 20)
                except Exception:
                    pass
            if (source in ("all", "goldenaudiobooks")) and s["sources"].get("goldenaudiobooks", True):
                try:
                    books += search_goldenaudiobooks(q, 20)
                except Exception:
                    pass
            if (source in ("all", "librivox")) and s["sources"].get("librivox"):
                try:
                    books += search_librivox(q, 20)
                except Exception:
                    pass
            if (source in ("all", "irc")) and s["sources"].get("irc"):
                try:
                    books += search_irc(q, 20)
                except Exception:
                    pass
            if (source in ("all", "magnet")) and q.startswith("magnet:?"):
                try:
                    books += search_magnet(q, 1)
                except Exception:
                    pass
            if (source in ("all", "knaben")) and s["sources"].get("knaben", True):
                try:
                    books += search_knaben(q, 20)
                except Exception:
                    pass
            if (source in ("all", "limetorrents")) and s["sources"].get("limetorrents", True):
                try:
                    books += search_limetorrents(q, 20)
                except Exception:
                    pass
            if (source in ("all", "audiobookbay")) and s["sources"].get("audiobookbay", True):
                try:
                    books += search_audiobookbay(q, 20)
                except Exception:
                    pass
            if (source in ("all", "piratebay")) and s["sources"].get("piratebay", True):
                try:
                    books += search_piratebay(q, 20)
                except Exception:
                    pass
            books = [b for b in books if is_audiobook_candidate(b)]
            owned = owned_index()
            for b in books:
                b["in_library"] = is_owned(b, owned)
            return self._send_json({"books": books})
        if route == "/api/downloads":
            body = self._read_body()
            if body.get("source") and body.get("source_id") and not (body.get("title") and body.get("author")):
                # Apps send just the search result's source and id; fill in the rest here.
                try:
                    rec = find_book_record(body["source"], body["source_id"])
                except LibraryError as e:
                    return self._send_json({"error": str(e)}, e.status)
                placeholder = _is_placeholder_book_record(rec, body["source_id"])
                if not rec or placeholder:
                    return self._send_json({"error": "That search result has expired. Search again."}, 404)
                body = {**rec, **{k: v for k, v in body.items() if v not in (None, "")}}
            if not body.get("title") or not body.get("author") or not body.get("source"):
                return self._send_json({"error": "title, author and source required"}, 400)
            if not is_audiobook_candidate(body):
                return self._send_json({"error": "This result is a video or ebook, not an audiobook."}, 400)
            id = create_download(body)
            enqueue_download(id)
            return self._send_json({"id": id, "status": "queued"})
        m = re.match(r"^/api/downloads/([a-z0-9]{6,32})/cancel$", route)
        if m:
            try:
                return self._send_json(cancel_download(m.group(1)))
            except CancelDownloadError as e:
                return self._send_json({"error": str(e)}, e.status)
        m = re.match(r"^/api/downloads/([a-z0-9]{6,32})/retry$", route)
        if m:
            d = get_download(m.group(1))
            if not d:
                return self._send_json({"error": "Not found"}, 404)
            if d.get("status") == "done":
                return self._send_json({"error": "Download is already complete"}, 409)
            started = enqueue_download(d["id"], allow_cancelled=True)
            cur = get_download(d["id"]) or d
            return self._send_json({"id": d["id"], "status": cur.get("status", "queued"), "already_active": not started})
        if route == "/api/settings":
            body = self._read_body()
            prev_scope = _discover_scope_info()
            set_settings(body)
            new_scope = _discover_scope_info()
            abs_changed = (prev_scope["abs_scope"] != new_scope["abs_scope"])
            if abs_changed:
                owned_invalidate(mark_discover=True, clear_index=True)
            if prev_scope["scope_id"] != new_scope["scope_id"]:
                try:
                    discover_run_due_refreshes(include_default=True)
                except Exception:
                    pass
            return self._send_json(public_settings())
        if route in ("/api/update/install", "/api/update/rollback"):
            body = self._read_body()
            try:
                if route.endswith("/install"):
                    return self._send_json(install_update(body.get("version"), force=bool(body.get("force"))))
                return self._send_json(rollback_update())
            except UpdateError as e:
                return self._send_json({"error": str(e)}, e.status)
        if route == "/api/torbox/test":
            body = self._read_body()
            return self._send_json(torbox_test(body.get("apiKey")))
        if route == "/api/torbox/cached":
            body = self._read_body()
            return self._send_json(torbox_cached_for_items(body.get("items") or []))
        if route == "/api/audiobookshelf/test":
            body = self._read_body()
            return self._send_json(abs_test(body.get("url"), body.get("apiKey")))
        if route == "/api/keys":
            body = self._read_body()
            return self._send_json(create_access_key(body.get("name")))
        if route == "/api/auth":
            body = self._read_body()
            want = bool(body.get("requireKey"))
            if want and not self._key_meta:
                # Stops you locking yourself out: this browser must already hold a working key.
                return self._send_json({"error": "Enter a valid access key in this browser first"}, 400)
            set_setting("authRequireKey", want)
            return self._send_json({"requireKey": auth_required()})
        if route in ("/api/library/rename", "/api/library/split", "/api/library/delete", "/api/library/rescan"):
            body = self._read_body()
            try:
                if route.endswith("/rename"):
                    return self._send_json(library_rename(body.get("path"), body.get("author"), body.get("title")))
                if route.endswith("/split"):
                    return self._send_json(library_split(body.get("path")))
                if route.endswith("/delete"):
                    if body.get("confirm") is not True:
                        return self._send_json({"error": "confirm must be true"}, 400)
                    return self._send_json(library_delete(body.get("path")))
                return self._send_json({"rescan": abs_rescan()})
            except LibraryError as e:
                return self._send_json({"error": str(e)}, e.status)
        if route == "/api/audiobookshelf/match-unmatched":
            try:
                return self._send_json(_abs_match_all_unmatched())
            except Exception as e:
                return self._send_json({"error": str(e)[:300]}, 502)
        return self._send_json({"error": "Not found"}, 404)

    def _route_delete(self):
        url = urllib.parse.urlparse(self.path)
        route = self._gate(url.path)
        if route is None:
            return
        m = re.match(r"^/api/search/jobs/([a-f0-9]{16,64})$", route)
        if m:
            snap = cancel_search_job(m.group(1), owner_id=self._search_owner_id())
            if not snap:
                return self._send_json({"error": "Not found"}, 404)
            return self._send_json(snap)
        m = re.match(r"^/api/keys/([a-f0-9]{6,32})$", route)
        if m:
            if auth_required() and len(list_access_keys()) <= 1:
                return self._send_json({"error": "Turn off \"Require an access key\" before revoking the last key"}, 409)
            if not revoke_access_key(m.group(1)):
                return self._send_json({"error": "Not found"}, 404)
            return self._send_json({"revoked": m.group(1)})
        m = re.match(r"^/api/downloads/([a-z0-9]{6,32})$", route)
        if m:
            d = get_download(m.group(1))
            if not d:
                return self._send_json({"error": "Not found"}, 404)
            delete_download(d["id"])
            return self._send_json({"deleted": d["id"]})
        return self._send_json({"error": "Not found"}, 404)

    def _stream_download(self, id):
        d = get_download(id)
        if not d or not d.get("path"):
            return self._send_json({"error": "Not found"}, 404)
        path = Path(d["path"])
        if not path.exists():
            return self._send_json({"error": "File missing"}, 404)
        size = path.stat().st_size
        range_header = self.headers.get("Range")
        ext_map = {".mp3": "audio/mpeg", ".m4b": "audio/mp4", ".m4a": "audio/mp4",
                   ".html": "text/html; charset=utf-8", ".htm": "text/html; charset=utf-8",
                   ".txt": "text/plain; charset=utf-8",
                   ".pdf": "application/pdf",
                   ".epub": "application/epub+zip",
                   ".zip": "application/zip"}
        ctype = ext_map.get(path.suffix.lower(), "application/octet-stream")
        if range_header:
            m = re.match(r"bytes=(\d+)-(\d*)", range_header)
            if m:
                start = int(m.group(1))
                end = int(m.group(2)) if m.group(2) else size - 1
                end = min(end, size - 1)
                length = end - start + 1
                self.send_response(206)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
                self.send_header("Content-Length", str(length))
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                with open(path, "rb") as f:
                    f.seek(start)
                    remaining = length
                    while remaining > 0:
                        chunk = f.read(min(1024 * 256, remaining))
                        if not chunk:
                            break
                        try:
                            self.wfile.write(chunk)
                        except Exception:
                            break
                        remaining -= len(chunk)
                return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(size))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        with open(path, "rb") as f:
            while True:
                chunk = f.read(1024 * 256)
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except Exception:
                    break


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    maybe_hand_over_to_update()
    init_db()
    start_discover_background()
    resumed = resume_pending_downloads()
    if resumed:
        logging.info("Resuming %d interrupted/queued download(s) from previous run", len(resumed))
    lib = library_dir()
    print(f"Reverb v{APP_VERSION} serving on port {DEFAULT_PORT}")
    print(f"  Library:  {lib}")
    print(f"  Config:   {CONFIG_DIR}")
    print(f"  Container mode: {IN_CONTAINER}")
    if shutil.which("ffmpeg") is None:
        print("  WARNING: ffmpeg not found — M4B conversion and chapter merge will fail")
    if running_override():
        print(f"  Running installed update from {UPDATE_FILE} (original: {SCRIPT_DIR / 'app.py'})")
    server = ThreadingHTTPServer((BIND_HOST, DEFAULT_PORT), Handler)
    mark_update_started()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
