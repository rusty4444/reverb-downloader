"""Deterministic offline tests for resumable downloads, startup recovery,
queue ownership, TorBox, IRC DCC, and real aria2c continuation.

All tests run in isolated TemporaryDirectory workspaces with localhost-only
servers; no real library/settings/DB or external network is touched.
"""
import hashlib
import http.server
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.parse
import urllib.request

spec = importlib.util.spec_from_file_location("reverb", Path(__file__).resolve().parents[1] / "app.py")
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def _bencode(x):
    if isinstance(x, int):
        return f"i{x}e".encode()
    if isinstance(x, bytes):
        return f"{len(x)}:".encode() + x
    if isinstance(x, str):
        b = x.encode()
        return f"{len(b)}:".encode() + b
    if isinstance(x, list):
        return b"l" + b"".join(_bencode(i) for i in x) + b"e"
    if isinstance(x, dict):
        items = sorted((k.encode() if isinstance(k, str) else k, v) for k, v in x.items())
        return b"d" + b"".join(_bencode(k) + _bencode(v) for k, v in items) + b"e"
    raise TypeError(type(x))


class _IsolatedEnvMixin:
    """Redirect Reverb's CONFIG_DIR, DB_PATH, TEMP_DIR, COVERS_DIR, DEFAULT_LIBRARY
    into a fresh TemporaryDirectory for each test."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="reverb-test-")
        self.root = Path(self._td.name)
        self.cfg_dir = self.root / "config"
        self.lib_dir = self.root / "library"
        self.cfg_dir.mkdir(parents=True, exist_ok=True)
        self.lib_dir.mkdir(parents=True, exist_ok=True)
        self._patches = [
            patch.object(app, "CONFIG_DIR", self.cfg_dir),
            patch.object(app, "DB_PATH", self.cfg_dir / "reverb.db"),
            patch.object(app, "COVERS_DIR", self.cfg_dir / "covers"),
            patch.object(app, "TEMP_DIR", self.cfg_dir / "temp"),
            patch.object(app, "DEFAULT_LIBRARY", str(self.lib_dir)),
            patch.object(app, "_abs_scan_and_match", return_value=None),
        ]
        for p in self._patches:
            p.start()
        with app._dl_lock:
            app._dl_active.clear()
        app.init_db()
        app.set_setting("libraryPath", str(self.lib_dir))

    def tearDown(self):
        # Wait briefly for any daemon workers started by the test to wind down
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            with app._dl_lock:
                if not app._dl_active:
                    break
            time.sleep(0.05)
        for p in reversed(self._patches):
            p.stop()
        self._td.cleanup()


class _RangeFixtureServer:
    """Configurable local HTTP server for deterministic Range / validator / fault tests."""

    def __init__(self, files):
        # files: dict path -> {
        #   "data": bytes, "etag": str, "last_modified": str,
        #   "truncate_after": [int|None, ...],  # per-request cut points
        #   "ignore_range": bool,
        #   "ignore_if_range": bool,
        #   "bad_206_start": int|None,
        #   "bad_206_total": int|None,
        #   "bad_206_cl": int|None,
        #   "force_416_cr": str|None,
        #   "force_416_etag": str|None,
        #   "head_status": int,
        #   "head_cl": int|None,
        #   "head_etag": str|None,
        #   "delay_per_chunk": float,
        # }
        self.files = files
        self.requests = []  # list of dicts: {method, path, range, if_range, status, bytes_sent}
        self.lock = threading.Lock()
        self._counts = {}

        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _next_count(self, path):
                with parent.lock:
                    n = parent._counts.get(path, 0)
                    parent._counts[path] = n + 1
                    return n

            def _record(self, entry):
                with parent.lock:
                    parent.requests.append(entry)

            def do_HEAD(self):
                path = urllib.parse.urlsplit(self.path).path
                spec = parent.files.get(path)
                if not spec:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                st = spec.get("head_status", 200)
                data = spec["data"]
                self.send_response(st)
                if st == 200:
                    cl = spec.get("head_cl") if spec.get("head_cl") is not None else len(data)
                    self.send_header("Content-Length", str(cl))
                    etag = spec.get("head_etag") if spec.get("head_etag") is not None else spec.get("etag", "")
                    if etag:
                        self.send_header("ETag", etag)
                    if spec.get("last_modified"):
                        self.send_header("Last-Modified", spec["last_modified"])
                    self.send_header("Accept-Ranges", "bytes")
                else:
                    self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                self._record({"method": "HEAD", "path": path, "range": None, "if_range": None, "status": st, "bytes_sent": 0})

            def do_GET(self):
                path = urllib.parse.urlsplit(self.path).path
                spec = parent.files.get(path)
                if not spec:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                idx = self._next_count(path)
                data = spec["data"]
                total = len(data)
                etag = spec.get("etag", "")
                lm = spec.get("last_modified", "")
                rng = self.headers.get("Range")
                if_rng = self.headers.get("If-Range")
                trunc_list = spec.get("truncate_after") or []
                trunc = trunc_list[idx] if idx < len(trunc_list) else None

                # Decide 200 vs 206 vs 416
                want_range = bool(rng) and not spec.get("ignore_range")
                if want_range and if_rng and not spec.get("ignore_if_range"):
                    if if_rng != etag and if_rng != lm:
                        want_range = False

                if want_range:
                    if spec.get("force_416_cr") is not None:
                        self.send_response(416)
                        if spec["force_416_cr"]:
                            self.send_header("Content-Range", spec["force_416_cr"])
                        if spec.get("force_416_etag"):
                            self.send_header("ETag", spec["force_416_etag"])
                        self.send_header("Content-Length", "0")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self._record({"method": "GET", "path": path, "range": rng, "if_range": if_rng, "status": 416, "bytes_sent": 0})
                        return
                    m = app.re.match(r"^bytes=(\d+)-(\d*)$", rng.strip())
                    start = int(m.group(1)) if m else 0
                    end = int(m.group(2)) if (m and m.group(2)) else (total - 1)
                    if start >= total:
                        self.send_response(416)
                        self.send_header("Content-Range", f"bytes */{total}")
                        if etag and not spec.get("omit_416_etag"):
                            self.send_header("ETag", etag)
                        if lm and not spec.get("omit_416_lm"):
                            self.send_header("Last-Modified", lm)
                        self.send_header("Content-Length", "0")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self._record({"method": "GET", "path": path, "range": rng, "if_range": if_rng, "status": 416, "bytes_sent": 0})
                        return
                    end = min(end, total - 1)
                    body = data[start:end + 1]
                    rep_start = spec["bad_206_start"] if spec.get("bad_206_start") is not None else start
                    rep_total = spec["bad_206_total"] if spec.get("bad_206_total") is not None else total
                    rep_end = rep_start + len(body) - 1 if spec.get("bad_206_start") is not None else end
                    rep_cl = spec["bad_206_cl"] if spec.get("bad_206_cl") is not None else len(body)
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {rep_start}-{rep_end}/{rep_total}")
                    self.send_header("Content-Length", str(rep_cl))
                    if etag:
                        self.send_header("ETag", etag)
                    if lm:
                        self.send_header("Last-Modified", lm)
                    self.send_header("Accept-Ranges", "bytes")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    to_send = body[:trunc] if trunc is not None else body
                    sent = self._write_body(to_send, spec.get("delay_per_chunk", 0.0))
                    self._record({"method": "GET", "path": path, "range": rng, "if_range": if_rng, "status": 206, "bytes_sent": sent})
                    return

                self.send_response(200)
                self.send_header("Content-Length", str(total))
                if etag:
                    self.send_header("ETag", etag)
                if lm:
                    self.send_header("Last-Modified", lm)
                self.send_header("Accept-Ranges", "none" if spec.get("ignore_range") else "bytes")
                self.send_header("Connection", "close")
                self.end_headers()
                to_send = data[:trunc] if trunc is not None else data
                sent = self._write_body(to_send, spec.get("delay_per_chunk", 0.0))
                self._record({"method": "GET", "path": path, "range": rng, "if_range": if_rng, "status": 200, "bytes_sent": sent})

            def _write_body(self, payload, delay):
                sent = 0
                step = 8192
                for i in range(0, len(payload), step):
                    chunk = payload[i:i + step]
                    try:
                        self.wfile.write(chunk)
                        self.wfile.flush()
                        sent += len(chunk)
                    except OSError:
                        break
                    if delay:
                        time.sleep(delay)
                return sent

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @property
    def base_url(self):
        return f"http://127.0.0.1:{self.server.server_port}"


class ResumableHTTPTests(_IsolatedEnvMixin, unittest.TestCase):
    def test_same_length_resource_without_validator_is_not_spliced(self):
        old = b'A' * (2 * 1024 * 1024)
        new = b'B' * len(old)
        files = {'/audio': {'data': old, 'truncate_after': [1024 * 1024, None]}}
        with _RangeFixtureServer(files) as server:
            dest = self.root / 'novalidator.mp3'
            url = server.base_url + '/audio'
            with self.assertRaises(RuntimeError):
                app._stream_to_file(url, dest, 'test')
            files['/audio']['data'] = new
            app._stream_to_file(url, dest, 'test')
            self.assertEqual(_sha256(dest.read_bytes()), _sha256(new))
            self.assertIsNone(server.requests[-1]['range'])

    def test_midstream_interruption_and_range_resume_exact_hash_and_bytes(self):
        payload = bytes((i * 37) % 256 for i in range(200_000))
        files = {
            "/book.mp3": {
                "data": payload,
                "etag": '"v1-exact"',
                "last_modified": "Wed, 21 Oct 2025 07:28:00 GMT",
                "truncate_after": [65_536, 50_000, None],
            }
        }
        dest = self.cfg_dir / "temp" / "dl-http1" / "book.mp3"
        with _RangeFixtureServer(files) as srv:
            url = srv.base_url + "/book.mp3"
            # Attempt 1: truncated at 65_536 bytes
            with self.assertRaises(RuntimeError) as ctx1:
                app._http_download_resumable(url, dest)
            self.assertIn("Truncated", str(ctx1.exception))
            self.assertFalse(dest.exists())
            self.assertEqual(dest.with_name("book.mp3.part").stat().st_size, 65_536)

            # Attempt 2: resumes with Range: bytes=65536- and If-Range: "v1-exact", truncated after 50_000 more
            with self.assertRaises(RuntimeError) as ctx2:
                app._http_download_resumable(url, dest)
            self.assertIn("Truncated", str(ctx2.exception))
            self.assertFalse(dest.exists())
            self.assertEqual(dest.with_name("book.mp3.part").stat().st_size, 115_536)

            # Attempt 3: resumes from 115_536 and finishes remaining 84_464 bytes
            app._http_download_resumable(url, dest)
            self.assertTrue(dest.exists())
            self.assertFalse(dest.with_name("book.mp3.part").exists())
            self.assertEqual(_sha256(dest.read_bytes()), _sha256(payload))

            # Verify exact requests and total served bytes == len(payload) (no re-download!)
            self.assertEqual(len(srv.requests), 3)
            self.assertIsNone(srv.requests[0]["range"])
            self.assertEqual(srv.requests[1]["range"], "bytes=65536-")
            self.assertEqual(srv.requests[1]["if_range"], '"v1-exact"')
            self.assertEqual(srv.requests[2]["range"], "bytes=115536-")
            self.assertEqual(srv.requests[2]["if_range"], '"v1-exact"')
            self.assertEqual([r["bytes_sent"] for r in srv.requests], [65_536, 50_000, 84_464])
            self.assertEqual(sum(r["bytes_sent"] for r in srv.requests), len(payload))

            # Attempt 4: already verified complete -> 0 additional HTTP requests!
            app._http_download_resumable(url, dest)
            self.assertEqual(len(srv.requests), 3)

    def test_ignored_range_200_replaces_safely_rather_than_appending(self):
        payload = b"ABCD" * 20_000
        files = {
            "/no-range.mp3": {
                "data": payload,
                "etag": '"nr1"',
                "ignore_range": True,
                "truncate_after": [25_000, None],
            }
        }
        dest = self.cfg_dir / "temp" / "dl-nr" / "book.mp3"
        with _RangeFixtureServer(files) as srv:
            url = srv.base_url + "/no-range.mp3"
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(url, dest)
            self.assertEqual(dest.with_name("book.mp3.part").stat().st_size, 25_000)

            # Retry sends Range, server ignores and returns 200 with full body -> must replace, not append
            app._http_download_resumable(url, dest)
            self.assertEqual(dest.stat().st_size, len(payload))
            self.assertEqual(_sha256(dest.read_bytes()), _sha256(payload))
            self.assertEqual(srv.requests[1]["status"], 200)

    def test_changed_validator_honoring_if_range_and_ignoring_if_range(self):
        v1 = b"1" * 60_000
        v2 = b"2" * 70_000
        # Case A: Server honors If-Range -> returns 200 with v2
        files_a = {"/f.mp3": {"data": v1, "etag": '"v1"', "truncate_after": [20_000, None]}}
        dest_a = self.cfg_dir / "temp" / "dl-va" / "f.mp3"
        with _RangeFixtureServer(files_a) as srv:
            url = srv.base_url + "/f.mp3"
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(url, dest_a)
            files_a["/f.mp3"]["data"] = v2
            files_a["/f.mp3"]["etag"] = '"v2"'
            app._http_download_resumable(url, dest_a)
            self.assertEqual(_sha256(dest_a.read_bytes()), _sha256(v2))
            self.assertEqual(srv.requests[1]["status"], 200)

        # Case B: Server IGNORES If-Range and sends 206 with new ETag -> client rejects splice & restarts clean!
        files_b = {
            "/f.mp3": {
                "data": v1,
                "etag": '"v1"',
                "ignore_if_range": True,
                "truncate_after": [20_000, None, None],
            }
        }
        dest_b = self.cfg_dir / "temp" / "dl-vb" / "f.mp3"
        with _RangeFixtureServer(files_b) as srv:
            url = srv.base_url + "/f.mp3"
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(url, dest_b)
            files_b["/f.mp3"]["data"] = v2
            files_b["/f.mp3"]["etag"] = '"v2"'
            app._http_download_resumable(url, dest_b)
            self.assertEqual(_sha256(dest_b.read_bytes()), _sha256(v2))
            # Request 1 got 206 with mismatched ETag, request 2 restarted cleanly with no Range -> 200
            self.assertEqual(srv.requests[1]["status"], 206)
            self.assertIsNone(srv.requests[2]["range"])
            self.assertEqual(srv.requests[2]["status"], 200)

    def test_changed_url_does_not_splice_stale_bytes(self):
        v1 = b"X" * 40_000
        v2 = b"Y" * 40_000
        files = {
            "/old.mp3": {"data": v1, "etag": '"same"', "truncate_after": [15_000]},
            "/new.mp3": {"data": v2, "etag": '"same"'},
        }
        dest = self.cfg_dir / "temp" / "dl-url" / "book.mp3"
        with _RangeFixtureServer(files) as srv:
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(srv.base_url + "/old.mp3", dest)
            app._http_download_resumable(srv.base_url + "/new.mp3", dest)
            self.assertEqual(_sha256(dest.read_bytes()), _sha256(v2))
            # Second request must NOT have sent a Range header against /new.mp3
            self.assertIsNone(srv.requests[1]["range"])

    def test_bad_206_offset_and_content_length_rejected_without_corrupting(self):
        payload = b"Z" * 50_000
        files = {
            "/bad-offset.mp3": {
                "data": payload,
                "etag": '"bo"',
                "truncate_after": [20_000, None],
                "bad_206_start": 0,  # lies about offset when client asks for 20000-
            },
            "/bad-cl.mp3": {
                "data": payload,
                "etag": '"bc"',
                "truncate_after": [20_000, None],
                "bad_206_cl": 12345,  # disagrees with Content-Range length
            },
        }
        with _RangeFixtureServer(files) as srv:
            d1 = self.cfg_dir / "temp" / "dl-bo" / "a.mp3"
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(srv.base_url + "/bad-offset.mp3", d1)
            with self.assertRaises(RuntimeError) as e1:
                app._http_download_resumable(srv.base_url + "/bad-offset.mp3", d1)
            self.assertIn("offset", str(e1.exception).lower())
            self.assertFalse(d1.exists())
            self.assertEqual(d1.with_name("a.mp3.part").stat().st_size, 20_000)

            d2 = self.cfg_dir / "temp" / "dl-bc" / "b.mp3"
            with self.assertRaises(RuntimeError):
                app._http_download_resumable(srv.base_url + "/bad-cl.mp3", d2)
            with self.assertRaises(RuntimeError) as e2:
                app._http_download_resumable(srv.base_url + "/bad-cl.mp3", d2)
            self.assertIn("content-length", str(e2.exception).lower())
            self.assertFalse(d2.exists())

    def test_416_verified_complete_vs_unverified_spurious(self):
        payload = b"P" * 32_768
        # Case A: Partial already holds all bytes (e.g. crash before rename); server returns 416 with matching validator
        files_ok = {"/done.mp3": {"data": payload, "etag": '"ok416"'}}
        dest_ok = self.cfg_dir / "temp" / "dl-416ok" / "done.mp3"
        dest_ok.parent.mkdir(parents=True, exist_ok=True)
        with _RangeFixtureServer(files_ok) as srv:
            url = srv.base_url + "/done.mp3"
            dest_ok.with_name("done.mp3.part").write_bytes(payload)
            app._write_json_atomic(dest_ok.with_name("done.mp3.meta.json"), {
                "resource_key": "url:" + app._url_hash(url),
                "etag": '"ok416"',
                "last_modified": "",
                "total_size": len(payload),
                "completed": False,
                "size": 0,
            })
            app._http_download_resumable(url, dest_ok)
            self.assertTrue(dest_ok.exists())
            self.assertEqual(_sha256(dest_ok.read_bytes()), _sha256(payload))
            self.assertEqual(len(srv.requests), 1)
            self.assertEqual(srv.requests[0]["status"], 416)
            self.assertEqual(srv.requests[0]["bytes_sent"], 0)

        # Case B: Spurious 416 (server ignores If-Range and omits ETag on 416) -> MUST NOT trust as complete!
        new_payload = b"Q" * 32_768
        files_bad = {
            "/changed.mp3": {
                "data": new_payload,
                "etag": '"new-etag"',
                "ignore_if_range": True,
                "omit_416_etag": True,  # forces HEAD verification which sees new-etag!
            }
        }
        dest_bad = self.cfg_dir / "temp" / "dl-416bad" / "changed.mp3"
        dest_bad.parent.mkdir(parents=True, exist_ok=True)
        with _RangeFixtureServer(files_bad) as srv:
            url = srv.base_url + "/changed.mp3"
            dest_bad.with_name("changed.mp3.part").write_bytes(payload)  # stale bytes of same size!
            app._write_json_atomic(dest_bad.with_name("changed.mp3.meta.json"), {
                "resource_key": "url:" + app._url_hash(url),
                "etag": '"old-etag"',
                "last_modified": "",
                "total_size": len(payload),
                "completed": False,
                "size": 0,
            })
            app._http_download_resumable(url, dest_bad)
            self.assertEqual(_sha256(dest_bad.read_bytes()), _sha256(new_payload))
            self.assertEqual([r["method"] for r in srv.requests], ["GET", "HEAD", "GET"])
            self.assertIsNone(srv.requests[2]["range"])

    def test_signed_url_never_leaked_in_metadata_or_errors(self):
        secret_token = "SUPER_SECRET_TOKEN_987654"
        files = {"/dl": {"data": b"abc", "etag": '"t1"', "truncate_after": [1]}}
        dest = self.cfg_dir / "temp" / "dl-sec" / "f.mp3"
        with _RangeFixtureServer(files) as srv:
            signed_url = f"{srv.base_url}/dl?token={secret_token}&sig=mysecret"
            with self.assertRaises(RuntimeError) as ctx:
                app._http_download_resumable(signed_url, dest)
            self.assertNotIn(secret_token, str(ctx.exception))
            meta_txt = dest.with_name("f.mp3.meta.json").read_text(encoding="utf-8")
            self.assertNotIn(secret_token, meta_txt)
            self.assertNotIn("mysecret", meta_txt)


class ChapterAndConversionResumeTests(_IsolatedEnvMixin, unittest.TestCase):
    def test_chapter_checkpoints_skip_completed_and_resume_partial(self):
        ch0 = b"ID3-ch0-" + bytes(range(256)) * 100
        ch1 = b"ID3-ch1-" + bytes(reversed(range(256))) * 150
        ch2 = b"ID3-ch2-" + b"C" * 16_000
        files = {
            "/ch0.mp3": {"data": ch0, "etag": '"c0"'},
            "/ch1.mp3": {"data": ch1, "etag": '"c1"', "truncate_after": [12_000, None]},
            "/ch2.mp3": {"data": ch2, "etag": '"c2"'},
        }
        with _RangeFixtureServer(files) as srv:
            urls = [srv.base_url + "/ch0.mp3", srv.base_url + "/ch1.mp3", srv.base_url + "/ch2.mp3"]
            rec = {
                "source": "librivox",
                "source_id": "lv1",
                "title": "Chapter Book",
                "author": "Test Author",
                "chapter_urls": urls,
            }
            dl_id = app.create_download(rec)
            d = app.get_download(dl_id)

            # Place a fake unverified file at 000.mp3 BEFORE attempt 1 -> must NOT be trusted without checkpoint!
            ws = app._dl_workspace(dl_id)
            ws.mkdir(parents=True, exist_ok=True)
            (ws / "000.mp3").write_bytes(b"FAKE" * 100)

            with patch.object(app, "_verify_audio", return_value=True):
                # Attempt 1: downloads ch0 completely, ch1 drops at 12_000 bytes
                with self.assertRaises(RuntimeError):
                    app._download_chapters(d, rec)
                self.assertEqual([r["path"] for r in srv.requests], ["/ch0.mp3", "/ch1.mp3"])
                self.assertEqual((ws / "000.mp3").read_bytes(), ch0)
                self.assertEqual((ws / "001.mp3.part").stat().st_size, 12_000)

                # Attempt 2 (retry / restart): ch0 MUST NOT be requested again; ch1 resumes via Range!
                app._download_chapters(app.get_download(dl_id), rec)

            self.assertEqual([r["path"] for r in srv.requests], ["/ch0.mp3", "/ch1.mp3", "/ch1.mp3", "/ch2.mp3"])
            self.assertEqual(srv.requests[2]["range"], "bytes=12000-")
            self.assertEqual(srv.requests[1]["bytes_sent"] + srv.requests[2]["bytes_sent"], len(ch1))

            # Verify final library files match exact hashes and workspace cleaned up
            book_dir = self.lib_dir / "Test Author" / "Chapter Book"
            self.assertEqual((book_dir / "Chapter 001.mp3").read_bytes(), ch0)
            self.assertEqual((book_dir / "Chapter 002.mp3").read_bytes(), ch1)
            self.assertEqual((book_dir / "Chapter 003.mp3").read_bytes(), ch2)
            self.assertEqual(app.get_download(dl_id)["status"], "done")
            self.assertFalse(ws.exists())

    def test_conversion_failure_skips_transfer_on_retry(self):
        mp3_bytes = b"MP3DATA" * 4000
        files = {"/single.mp3": {"data": mp3_bytes, "etag": '"s1"'}}
        with _RangeFixtureServer(files) as srv:
            rec = {
                "source": "librivox",
                "source_id": "lv-single",
                "title": "Single Book",
                "author": "Single Author",
                "chapter_urls": [srv.base_url + "/single.mp3"],
                "format": "m4b",
            }
            dl_id = app.create_download(rec)
            ws = app._dl_workspace(dl_id)

            conv_calls = []

            def fake_convert(src_mp3, title, author, narrator, cover_url, out_path, chapters=None, on_progress=None, work_dir=None):
                conv_calls.append(Path(src_mp3).read_bytes())
                if len(conv_calls) == 1:
                    # Simulate partial corrupt output before ffmpeg failure
                    Path(out_path).write_bytes(b"PARTIAL_M4B")
                    raise RuntimeError("simulated ffmpeg crash")
                # On retry, conv_dir must have been cleaned (no stale partial output)
                self.assertFalse(Path(out_path).exists())
                Path(out_path).write_bytes(b"VALID_M4B_OUTPUT")
                return out_path

            with patch.object(app, "get_librivox_book", return_value=rec) as get_lv, \
                 patch.object(app, "_verify_audio", return_value=True), \
                 patch.object(app, "_probe_duration", return_value=120.0), \
                 patch.object(app, "_embedded_chapter_boundaries", return_value=[]), \
                 patch.object(app, "_detect_chapters", return_value=[]), \
                 patch.object(app, "_convert_to_m4b", side_effect=fake_convert):
                # Attempt 1: downloads single.mp3, conversion fails -> workspace preserved
                with self.assertRaises(RuntimeError):
                    app._download_librivox(app.get_download(dl_id))
                self.assertEqual(len(srv.requests), 1)
                self.assertEqual(get_lv.call_count, 1)
                self.assertTrue((ws / "000.mp3").exists())

                # Attempt 2: skips provider lookup AND HTTP transfer completely, restarts conversion cleanly
                app._download_librivox(app.get_download(dl_id))
                self.assertEqual(len(srv.requests), 1)
                self.assertEqual(get_lv.call_count, 1)
                self.assertEqual(len(conv_calls), 2)
                self.assertEqual(conv_calls[1], mp3_bytes)
                out_file = self.lib_dir / "Single Author" / "Single Book" / "Single Book.m4b"
                self.assertEqual(out_file.read_bytes(), b"VALID_M4B_OUTPUT")
                self.assertFalse(ws.exists())


class StartupRecoveryAndQueueOwnershipTests(_IsolatedEnvMixin, unittest.TestCase):
    def _seed_row(self, title, status, progress_pct=None, error="", detail=""):
        dl_id = app.create_download({
            "source": "librivox",
            "source_id": "src-" + title,
            "title": title,
            "author": "Author",
        })
        app.update_download(dl_id, status=status, progress_pct=progress_pct, error=error, detail=detail)
        ws = app._dl_workspace(dl_id)
        ws.mkdir(parents=True, exist_ok=True)
        (ws / "marker.part").write_bytes(b"partial-bytes")
        return dl_id, ws

    def test_sqlite_startup_recovery_and_workspace_retention(self):
        id_q, ws_q = self._seed_row("WasQueued", "queued", progress_pct=10)
        id_dl, ws_dl = self._seed_row("WasDownloading", "downloading", progress_pct=42, detail="Downloading 42%")
        id_cv, ws_cv = self._seed_row("WasConverting", "converting", progress_pct=75, detail="Converting 75%")
        id_fail, ws_fail = self._seed_row("OldFailed", "failed", progress_pct=20, error="404 Not Found", detail="Failed")
        id_done, ws_done = self._seed_row("AlreadyDone", "done", progress_pct=100, detail="Done")

        orphan_ws = app.TEMP_DIR / "dl-orphan123456"
        orphan_ws.mkdir(parents=True, exist_ok=True)
        (orphan_ws / "junk").write_bytes(b"x")
        old_chunks = app.TEMP_DIR / "chunks-deadbeef"
        old_chunks.mkdir(parents=True, exist_ok=True)
        (old_chunks / "seg.m4a").write_bytes(b"x")

        # Simulate server restart: init_db() followed by resume_pending_downloads()
        recoverable = app.init_db()
        self.assertEqual(set(recoverable), {id_q, id_dl, id_cv})

        # Verify statuses and preserved progress_pct
        self.assertEqual(app.get_download(id_q)["status"], "queued")
        self.assertEqual(app.get_download(id_dl)["status"], "queued")
        self.assertEqual(app.get_download(id_dl)["progress_pct"], 42)
        self.assertEqual(app.get_download(id_cv)["status"], "queued")
        self.assertEqual(app.get_download(id_cv)["progress_pct"], 75)
        self.assertEqual(app.get_download(id_fail)["status"], "failed")
        self.assertEqual(app.get_download(id_fail)["error"], "404 Not Found")
        self.assertEqual(app.get_download(id_done)["status"], "done")

        # Workspaces preserved for queued/downloading/converting/failed; cleaned for done/orphan/chunks
        self.assertTrue((ws_q / "marker.part").exists())
        self.assertTrue((ws_dl / "marker.part").exists())
        self.assertTrue((ws_cv / "marker.part").exists())
        self.assertTrue((ws_fail / "marker.part").exists())
        self.assertFalse(ws_done.exists())
        self.assertFalse(orphan_ws.exists())
        self.assertFalse(old_chunks.exists())

        enqueued = []
        with patch.object(app, "enqueue_download", side_effect=lambda rid, **kw: enqueued.append(rid) or True):
            resumed = app.resume_pending_downloads()
        self.assertEqual(set(resumed), {id_q, id_dl, id_cv})
        self.assertEqual(set(enqueued), {id_q, id_dl, id_cv})
        self.assertNotIn(id_fail, enqueued)
        self.assertNotIn(id_done, enqueued)

    def test_duplicate_retry_prevents_concurrent_workers_and_preserves_state(self):
        dl_id, ws = self._seed_row("ConcurrentRetry", "failed", progress_pct=55, error="dropped")
        entered = threading.Event()
        release = threading.Event()
        runs = []
        runs_lock = threading.Lock()

        def slow_download(d):
            with runs_lock:
                runs.append(d["id"])
            entered.set()
            release.wait(timeout=5)
            # Partial file in workspace must still be untouched when worker runs
            self.assertEqual((ws / "marker.part").read_bytes(), b"partial-bytes")
            app.update_download(d["id"], status="done", progress_pct=100, detail="Done")

        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        t_srv = threading.Thread(target=server.serve_forever, daemon=True)
        t_srv.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with patch.object(app, "auth_required", return_value=False), \
                 patch.object(app, "_download_librivox", side_effect=slow_download):
                # Trigger first retry via HTTP API
                req1 = urllib.request.Request(f"{base}/api/downloads/{dl_id}/retry", method="POST", data=b"{}", headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req1) as r1:
                    j1 = json.load(r1)
                self.assertEqual(j1["id"], dl_id)
                self.assertFalse(j1["already_active"])
                self.assertTrue(entered.wait(timeout=3))

                # Fire 5 concurrent duplicate retries while worker is active
                dup_results = []
                def call_retry():
                    req = urllib.request.Request(f"{base}/api/downloads/{dl_id}/retry", method="POST", data=b"{}", headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(req) as resp:
                        dup_results.append(json.load(resp))
                threads = [threading.Thread(target=call_retry) for _ in range(5)]
                for th in threads:
                    th.start()
                for th in threads:
                    th.join(timeout=5)

                self.assertEqual(len(dup_results), 5)
                self.assertTrue(all(x["already_active"] for x in dup_results))
                self.assertEqual(len(runs), 1)

                release.set()
                # Wait for completion
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline and app.get_download(dl_id)["status"] != "done":
                    time.sleep(0.05)
                self.assertEqual(app.get_download(dl_id)["status"], "done")
                self.assertEqual(len(runs), 1)

                # Retrying an already-done download returns 409 and does NOT start a worker
                req_done = urllib.request.Request(f"{base}/api/downloads/{dl_id}/retry", method="POST", data=b"{}", headers={"Content-Type": "application/json"})
                with self.assertRaises(urllib.error.HTTPError) as caught:
                    urllib.request.urlopen(req_done)
                self.assertEqual(caught.exception.code, 409)
                self.assertEqual(len(runs), 1)
        finally:
            server.shutdown()
            server.server_close()
            t_srv.join(timeout=5)

    def test_delete_active_download_cancels_worker_and_cleans_workspace_without_race(self):
        dl_id = app.create_download({
            "source": "librivox",
            "source_id": "del-active",
            "title": "Delete Me",
            "author": "Author",
        })
        ws = app._dl_workspace(dl_id)
        started = threading.Event()
        cancelled_seen = threading.Event()

        def active_worker(d):
            ws.mkdir(parents=True, exist_ok=True)
            (ws / "inprogress.part").write_bytes(b"12345")
            started.set()
            for _ in range(100):
                try:
                    app._check_cancelled(d["id"])
                except app._DownloadCancelled:
                    cancelled_seen.set()
                    raise
                time.sleep(0.02)

        with patch.object(app, "_download_librivox", side_effect=active_worker):
            self.assertTrue(app.enqueue_download(dl_id))
            self.assertTrue(started.wait(timeout=3))
            self.assertTrue(ws.exists())

            app.delete_download(dl_id)

            self.assertTrue(cancelled_seen.wait(timeout=3))
            self.assertIsNone(app.get_download(dl_id))
            self.assertFalse(ws.exists())
            with app._dl_lock:
                self.assertNotIn(dl_id, app._dl_active)


class TorrentTorBoxAndAria2Tests(_IsolatedEnvMixin, unittest.TestCase):
    def test_app_version_bumped(self):
        self.assertEqual(app.APP_VERSION, "0.5.5")

    def test_aria2_cmd_contains_resumable_flags(self):
        cmd = app._aria2_build_cmd("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567", Path("/tmp/bt"))
        for expected in (
            "--continue=true",
            "--auto-file-renaming=false",
            "--allow-overwrite=false",
            "--check-integrity=true",
            "--auto-save-interval=15",
            "--bt-save-metadata=true",
            "--bt-load-saved-metadata=true",
            "--bt-hash-check-seed=false",
            "--seed-time=0",
        ):
            self.assertIn(expected, cmd)

    def test_smart_torbox_fallback_preserves_aria2_partials(self):
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "mag1",
            "title": "Smart Fallback Book",
            "author": "Author",
            "audio_url": "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        })
        d = app.get_download(dl_id)
        ws = app._dl_workspace(dl_id)
        aria_dir = ws / "bt"
        torbox_dir = ws / "torbox"
        aria_dir.mkdir(parents=True, exist_ok=True)

        def fake_aria(row, aria_input, dl_dir):
            (dl_dir / "book.mp3").write_bytes(b"ARIA_PARTIAL_BYTES")
            (dl_dir / "book.mp3.aria2").write_bytes(b"CONTROL_DATA")
            raise RuntimeError("aria2c stalled")

        tb_calls = []

        def fake_tb(row, target, dl_dir, cfg, only_if_cached=False):
            tb_calls.append((only_if_cached, Path(dl_dir)))
            if only_if_cached:
                return False
            raise app.TorBoxError("TorBox monthly limit reached", "LIMIT")

        with patch.object(app, "torbox_config", return_value={"apiKey": "k", "mode": "smart", "removeAfter": True}), \
             patch.object(app.shutil, "which", return_value="/usr/bin/aria2c"), \
             patch.object(app, "_aria2_download", side_effect=fake_aria), \
             patch.object(app, "_torbox_download", side_effect=fake_tb):
            with self.assertRaises(app.TorBoxError):
                app._torrent_fetch_stage(d, d["audio_url"], aria_dir, torbox_dir, {"torbox": False})

        # aria2c partials and .aria2 control file MUST still be intact!
        self.assertEqual((aria_dir / "book.mp3").read_bytes(), b"ARIA_PARTIAL_BYTES")
        self.assertEqual((aria_dir / "book.mp3.aria2").read_bytes(), b"CONTROL_DATA")
        self.assertEqual(tb_calls[1][1], torbox_dir)

    def test_torbox_reuses_torbox_id_and_resumes_http_delivery(self):
        payload = bytes((i * 19) % 256 for i in range(90_000))
        files = {
            "/tb-file.mp3": {
                "data": payload,
                "etag": '"tb1"',
                "truncate_after": [40_000, None],
            }
        }
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "tb1",
            "title": "TorBox Book",
            "author": "Author",
            "audio_url": "magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        })
        dl_dir = app._dl_workspace(dl_id) / "torbox"

        add_calls = []
        mylist_calls = []
        reqdl_calls = []

        with _RangeFixtureServer(files) as srv:
            def fake_tb_req(method, path, key, params=None, json_body=None, form=None, timeout=30, auth_header=True):
                if path == "/v1/api/torrents/createtorrent":
                    add_calls.append(form)
                    return {"torrent_id": 777, "hash": "b" * 40}
                if path == "/v1/api/torrents/mylist":
                    mylist_calls.append(params)
                    return {
                        "id": 777,
                        "download_present": True,
                        "download_finished": True,
                        "files": [{"id": 10, "name": "TorBox Book/audio.mp3", "size": len(payload)}],
                    }
                if path == "/v1/api/torrents/requestdl":
                    reqdl_calls.append(params)
                    # Fail the 2nd requestdl call so Attempt 1 of _torbox_download aborts after
                    # writing 40_000 partial bytes, testing full retry + torbox_id reuse.
                    if len(reqdl_calls) == 2:
                        raise app.TorBoxError("simulated mid-transfer TorBox network error", "NETWORK")
                    # Return a different signed query token on each call (like real TorBox)
                    return f"{srv.base_url}/tb-file.mp3?token=tbsecret_{len(reqdl_calls)}"
                raise AssertionError(f"Unexpected TorBox call: {method} {path}")

            with patch.object(app, "_torbox_request", side_effect=fake_tb_req), \
                 patch.object(app, "_sleep_cancellable", return_value=None):
                with self.assertRaises(app.TorBoxError):
                    app._torbox_download(app.get_download(dl_id), "magnet:?xt=urn:btih:" + "b" * 40, dl_dir, {"apiKey": "secretkey"})

                # torbox_id persisted and partial preserved!
                self.assertEqual(app.get_download(dl_id)["torbox_id"], "777")
                self.assertEqual(len(add_calls), 1)
                part = dl_dir / "TorBox Book" / "audio.mp3.part"
                self.assertEqual(part.stat().st_size, 40_000)

                # Retry: MUST reuse torbox_id=777 (no second createtorrent!) and resume via Range!
                ok = app._torbox_download(app.get_download(dl_id), "magnet:?xt=urn:btih:" + "b" * 40, dl_dir, {"apiKey": "secretkey"})
                self.assertTrue(ok)
                self.assertEqual(len(add_calls), 1)
                final_f = dl_dir / "TorBox Book" / "audio.mp3"
                self.assertEqual(_sha256(final_f.read_bytes()), _sha256(payload))
                self.assertEqual(srv.requests[1]["range"], "bytes=40000-")
                self.assertEqual(sum(r["bytes_sent"] for r in srv.requests), len(payload))
                # Ensure signed token never stored in sidecar metadata
                meta_txt = final_f.with_name("audio.mp3.meta.json").read_text(encoding="utf-8")
                self.assertNotIn("tbsecret_", meta_txt)

    def test_collection_placement_failure_preserves_workspace_and_skips_redownload(self):
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "col1",
            "title": "Dune Collection",
            "author": "Frank Herbert",
            "audio_url": "magnet:?xt=urn:btih:cccccccccccccccccccccccccccccccccccccccc",
        })
        ws = app._dl_workspace(dl_id)
        bt_dir = ws / "bt"
        b1_src = bt_dir / "Book One" / "Book One.m4b"
        b2_src = bt_dir / "Book Two" / "Book Two.m4b"

        fetch_calls = []

        def fake_fetch(row, aria_input, a_dir, tb_dir, ctx):
            fetch_calls.append(1)
            b1_src.parent.mkdir(parents=True, exist_ok=True)
            b2_src.parent.mkdir(parents=True, exist_ok=True)
            b1_src.write_bytes(b"M4B-BOOK-ONE")
            b2_src.write_bytes(b"M4B-BOOK-TWO")
            return a_dir

        orig_place = app._place_file_atomic
        fail_second = [True]

        def flaky_place(src, dest):
            if fail_second[0] and "Book Two" in str(dest):
                fail_second[0] = False
                raise OSError("simulated disk full on book 2")
            return orig_place(src, dest)

        with patch.object(app, "_torrent_fetch_stage", side_effect=fake_fetch), \
             patch.object(app, "_verify_audio", return_value=True), \
             patch.object(app, "_place_file_atomic", side_effect=flaky_place):
            with self.assertRaises(OSError):
                app._download_torrent(app.get_download(dl_id))

            # Both source files in workspace MUST still be intact (no destructive move!)
            self.assertEqual(len(fetch_calls), 1)
            self.assertTrue(b1_src.exists())
            self.assertTrue(b2_src.exists())

            # Retry: skips _torrent_fetch_stage completely and completes both books!
            app._download_torrent(app.get_download(dl_id))
            self.assertEqual(len(fetch_calls), 1)
            self.assertEqual((self.lib_dir / "Frank Herbert" / "Book One" / "Book One.m4b").read_bytes(), b"M4B-BOOK-ONE")
            self.assertEqual((self.lib_dir / "Frank Herbert" / "Book Two" / "Book Two.m4b").read_bytes(), b"M4B-BOOK-TWO")
            self.assertEqual(app.get_download(dl_id)["status"], "done")
            self.assertFalse(ws.exists())

    @unittest.skipUnless(shutil.which("aria2c"), "aria2c binary required")
    def test_real_aria2_http_continuation(self):
        payload = os.urandom(256 * 1024)
        files = {
            "/aria-http.mp3": {
                "data": payload,
                "etag": '"ah1"',
                "truncate_after": [98_304, None],
            }
        }
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "ah1",
            "title": "Aria HTTP",
            "author": "Author",
        })
        d = app.get_download(dl_id)
        dl_dir = app._dl_workspace(dl_id) / "bt"
        dl_dir.mkdir(parents=True, exist_ok=True)
        with _RangeFixtureServer(files) as srv:
            url = srv.base_url + "/aria-http.mp3"
            # Run 1: server truncates at 98_304 bytes -> aria2c fails (max-tries=1) and leaves partial + .aria2
            with self.assertRaises(RuntimeError):
                app._aria2_download(d, url, dl_dir, extra_args=["--max-tries=1", "--retry-wait=0", "--split=1"])
            self.assertTrue((dl_dir / "aria-http.mp3").exists())
            self.assertTrue((dl_dir / "aria-http.mp3.aria2").exists())
            self.assertEqual((dl_dir / "aria-http.mp3").stat().st_size, 98_304)

            # Run 2: aria2c resumes from preserved .aria2 + partial using Range!
            app._aria2_download(d, url, dl_dir, extra_args=["--max-tries=1", "--retry-wait=0", "--split=1"])
            self.assertEqual(_sha256((dl_dir / "aria-http.mp3").read_bytes()), _sha256(payload))
            self.assertFalse((dl_dir / "aria-http.mp3.aria2").exists())
            ranged = [r for r in srv.requests if r["status"] == 206]
            self.assertEqual(len(ranged), 1)
            self.assertTrue(ranged[0]["range"].startswith("bytes=98304-"), ranged[0]["range"])
            self.assertEqual(ranged[0]["bytes_sent"], len(payload) - 98_304)

    @unittest.skipUnless(shutil.which("aria2c"), "aria2c binary required")
    def test_real_aria2_local_bittorrent_swarm_interrupt_and_resume(self):
        payload = os.urandom(512 * 1024)  # 32 pieces * 16 KiB
        piece_len = 16384
        pieces = b"".join(hashlib.sha1(payload[i:i + piece_len]).digest() for i in range(0, len(payload), piece_len))

        seed_dir = self.root / "bt-seed"
        seed_dir.mkdir(parents=True, exist_ok=True)
        (seed_dir / "swarm_book.mp3").write_bytes(payload)

        s1 = socket.socket()
        s1.bind(("127.0.0.1", 0))
        seed_port = s1.getsockname()[1]
        s1.close()
        s2 = socket.socket()
        s2.bind(("127.0.0.1", 0))
        leech_port = s2.getsockname()[1]
        s2.close()

        peers_compact = socket.inet_aton("127.0.0.1") + struct.pack("!H", seed_port)
        announces = []
        ann_lock = threading.Lock()

        class TrackerHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                port = int((qs.get("port") or ["0"])[0])
                left = int((qs.get("left") or ["-1"])[0])
                downloaded = int((qs.get("downloaded") or ["0"])[0])
                event = (qs.get("event") or [""])[0]
                if port == leech_port:
                    with ann_lock:
                        announces.append({"event": event, "left": left, "downloaded": downloaded})
                body = _bencode({b"interval": 5, b"peers": peers_compact})
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        tracker = http.server.ThreadingHTTPServer(("127.0.0.1", 0), TrackerHandler)
        t_trk = threading.Thread(target=tracker.serve_forever, daemon=True)
        t_trk.start()
        tracker_url = f"http://127.0.0.1:{tracker.server_port}/announce"

        tfile = self.root / "swarm_book.torrent"
        tfile.write_bytes(_bencode({
            b"announce": tracker_url.encode(),
            b"info": {
                b"name": b"swarm_book.mp3",
                b"piece length": piece_len,
                b"length": len(payload),
                b"pieces": pieces,
            },
        }))

        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "bt-swarm",
            "title": "Swarm Book",
            "author": "Author",
        })
        d = app.get_download(dl_id)
        leech_dir = app._dl_workspace(dl_id) / "bt"
        leech_dir.mkdir(parents=True, exist_ok=True)

        seeder = subprocess.Popen([
            "aria2c", "--dir", str(seed_dir), "--seed-ratio=0.0", "--seed-time=60",
            "--bt-seed-unverified=true", "--listen-port", str(seed_port),
            "--enable-dht=false", "--enable-peer-exchange=false", "--bt-enable-lpd=false",
            "--max-overall-upload-limit=120K",
            "--console-log-level=warn", "--summary-interval=0", str(tfile),
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        time.sleep(0.5)
        try:
            # Run 1: start real aria2c with Reverb's exact command builder, interrupt once >0% downloaded
            cmd1 = app._aria2_build_cmd(str(tfile), leech_dir, extra_args=[
                "--listen-port", str(leech_port),
                "--enable-dht=false", "--enable-peer-exchange=false",
                "--auto-save-interval=1", "--summary-interval=1",
                "--console-log-level=notice",
            ])
            p1 = subprocess.Popen(cmd1, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
            interrupted = False
            for line in p1.stdout:
                if "%" in line and "(0%)" not in line:
                    p1.terminate()
                    interrupted = True
                    break
            p1.wait(timeout=15)
            p1.stdout.close()
            self.assertTrue(interrupted, "Run 1 did not make progress before terminating")
            self.assertTrue((leech_dir / "swarm_book.mp3.aria2").exists(), ".aria2 control file not saved")
            self.assertTrue((leech_dir / "swarm_book.mp3").exists())

            with ann_lock:
                run1_count = len(announces)

            # Run 2: resume via app._aria2_download on the preserved leech_dir
            app._aria2_download(d, str(tfile), leech_dir, extra_args=[
                "--listen-port", str(leech_port),
                "--enable-dht=false", "--enable-peer-exchange=false",
                "--summary-interval=1",
            ])
            self.assertEqual(_sha256((leech_dir / "swarm_book.mp3").read_bytes()), _sha256(payload))

            with ann_lock:
                run2_ann = announces[run1_count:]
            started_ann = [a for a in run2_ann if a["event"] == "started"]
            self.assertTrue(started_ann, f"Expected started announce in run 2, got {run2_ann}")
            # Proof that aria2c resumed from verified pieces rather than starting from 0:
            self.assertLess(started_ann[0]["left"], len(payload))
            self.assertGreater(started_ann[0]["left"], 0)
            stopped_ann = [a for a in run2_ann if a["event"] == "stopped"]
            self.assertTrue(stopped_ann)
            self.assertEqual(stopped_ann[-1]["left"], 0)
            self.assertLess(stopped_ann[-1]["downloaded"], len(payload))
        finally:
            seeder.terminate()
            try:
                seeder.wait(timeout=5)
            except Exception:
                seeder.kill()
            if seeder.stdout:
                seeder.stdout.close()
            tracker.shutdown()
            tracker.server_close()
            t_trk.join(timeout=5)


class IRCDCCResumeTests(_IsolatedEnvMixin, unittest.TestCase):
    def _run_mock_irc_dcc_server(self, payload, filename, support_resume=True, cut_first_at=None):
        """Start a local mock IRC + DCC TCP server supporting or rejecting DCC RESUME."""
        longip = struct.unpack("!I", socket.inet_aton("127.0.0.1"))[0]
        state = {"dcc_attempts": 0, "resume_requested": [], "bytes_sent": []}
        stop_ev = threading.Event()

        irc_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        irc_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        irc_srv.bind(("127.0.0.1", 0))
        irc_srv.listen(4)
        irc_port = irc_srv.getsockname()[1]

        def serve_dcc(dcc_srv, cut_at, offset_holder):
            dcc_srv.settimeout(10)
            try:
                conn, _ = dcc_srv.accept()
                conn.settimeout(5)
                offset = offset_holder[0]
                chunk = payload[offset:]
                if cut_at is not None:
                    chunk = chunk[:cut_at]
                sent = 0
                for i in range(0, len(chunk), 8192):
                    part = chunk[i:i + 8192]
                    conn.sendall(part)
                    sent += len(part)
                state["bytes_sent"].append(sent)
                try:
                    conn.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
                time.sleep(0.05)
                conn.close()
            except Exception:
                pass
            finally:
                dcc_srv.close()

        def handle_irc():
            irc_srv.settimeout(1.0)
            while not stop_ev.is_set():
                try:
                    conn, _ = irc_srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                conn.settimeout(0.5)
                nick = "reverb"
                buf = b""
                pending_dcc = {}  # port -> offset_holder
                try:
                    while not stop_ev.is_set():
                        try:
                            data = conn.recv(4096)
                            if not data:
                                break
                        except socket.timeout:
                            continue
                        buf += data
                        while b"\r\n" in buf:
                            raw, buf = buf.split(b"\r\n", 1)
                            line = raw.decode("utf-8", "replace")
                            if line.startswith("NICK "):
                                nick = line.split(" ", 1)[1].strip()
                            elif line.startswith("USER "):
                                conn.sendall(f":mockirc 001 {nick} :Welcome\r\n".encode())
                            elif line.startswith("JOIN "):
                                chan = line.split(" ", 1)[1].strip()
                                conn.sendall(f":{nick}!u@h JOIN {chan}\r\n".encode())
                            elif line.startswith("PRIVMSG #ebooks :!BookBot"):
                                state["dcc_attempts"] += 1
                                dcc_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                                dcc_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                                dcc_srv.bind(("127.0.0.1", 0))
                                dcc_srv.listen(1)
                                dcc_port = dcc_srv.getsockname()[1]
                                offset_holder = [0]
                                pending_dcc[dcc_port] = offset_holder
                                cut = cut_first_at if state["dcc_attempts"] == 1 else None
                                threading.Thread(target=serve_dcc, args=(dcc_srv, cut, offset_holder), daemon=True).start()
                                conn.sendall(
                                    f":BookBot!b@h PRIVMSG {nick} :\x01DCC SEND {filename} {longip} {dcc_port} {len(payload)}\x01\r\n".encode()
                                )
                            elif "DCC RESUME" in line:
                                m = app.re.search(r"DCC RESUME\s+\S+\s+(\d+)\s+(\d+)", line)
                                if m:
                                    rport, rpos = int(m.group(1)), int(m.group(2))
                                    state["resume_requested"].append((rport, rpos))
                                    if support_resume and rport in pending_dcc:
                                        pending_dcc[rport][0] = rpos
                                        conn.sendall(
                                            f":BookBot!b@h PRIVMSG {nick} :\x01DCC ACCEPT {filename} {rport} {rpos}\x01\r\n".encode()
                                        )
                except OSError:
                    pass
                finally:
                    try:
                        conn.close()
                    except OSError:
                        pass

        t = threading.Thread(target=handle_irc, daemon=True)
        t.start()
        return irc_port, state, stop_ev, irc_srv, t

    def test_dcc_resume_accept_and_retained_completed_file(self):
        payload = bytes((i * 13) % 256 for i in range(64_000))
        irc_port, state, stop_ev, irc_srv, t = self._run_mock_irc_dcc_server(
            payload, "TestBook.m4b", support_resume=True, cut_first_at=24_000
        )
        client = app._IRCClient()
        try:
            dl_id = app.create_download({
                "source": "irc",
                "source_id": "irc1",
                "title": "DCC Book",
                "author": "DCC Author",
                "audio_url": "!BookBot TestBook.m4b",
            })
            irc_cfg = {"host": "127.0.0.1", "port": irc_port, "tls": False, "channel": "#ebooks", "nick": "reverbtest"}
            with patch.object(app, "_irc_client", client), \
                 patch.object(app, "get_settings", return_value={"libraryPath": str(self.lib_dir), "format": "m4b", "irc": irc_cfg}), \
                 patch.object(app, "_verify_audio", return_value=True):
                # Attempt 1: drops after 24_000 bytes -> partial preserved!
                with self.assertRaises(RuntimeError):
                    app._download_irc(app.get_download(dl_id))
                part = app._dl_workspace(dl_id) / "TestBook.m4b.part"
                self.assertEqual(part.stat().st_size, 24_000)

                # Attempt 2: bot accepts DCC RESUME -> only remaining 40_000 bytes sent!
                # Also simulate placement error to verify completed DCC file is retained on Attempt 3!
                with patch.object(app, "_place_file_atomic", side_effect=OSError("placement fail")):
                    with self.assertRaises(OSError):
                        app._download_irc(app.get_download(dl_id))
                self.assertEqual(state["dcc_attempts"], 2)
                self.assertEqual(len(state["resume_requested"]), 1)
                self.assertEqual(state["resume_requested"][0][1], 24_000)
                self.assertEqual(state["bytes_sent"], [24_000, 40_000])
                self.assertTrue((app._dl_workspace(dl_id) / "TestBook.m4b").exists())

                # Attempt 3: skips IRC completely, places retained file!
                app._download_irc(app.get_download(dl_id))
                self.assertEqual(state["dcc_attempts"], 2)
                out = self.lib_dir / "DCC Author" / "DCC Book" / "DCC Book.m4b"
                self.assertEqual(_sha256(out.read_bytes()), _sha256(payload))
                self.assertFalse(app._dl_workspace(dl_id).exists())
        finally:
            stop_ev.set()
            with client._conn_lock:
                client._close_locked()
            irc_srv.close()
            t.join(timeout=3)

    def test_dcc_unsupported_resume_falls_back_cleanly_from_zero(self):
        payload = bytes((i * 29) % 256 for i in range(48_000))
        irc_port, state, stop_ev, irc_srv, t = self._run_mock_irc_dcc_server(
            payload, "NoResume.m4b", support_resume=False, cut_first_at=20_000
        )
        client = app._IRCClient()
        try:
            dl_id = app.create_download({
                "source": "irc",
                "source_id": "irc2",
                "title": "No Resume Book",
                "author": "DCC Author",
                "audio_url": "!BookBot NoResume.m4b",
            })
            irc_cfg = {"host": "127.0.0.1", "port": irc_port, "tls": False, "channel": "#ebooks", "nick": "reverbtest"}
            orig_req_resume = client.request_dcc_resume
            with patch.object(app, "_irc_client", client), \
                 patch.object(client, "request_dcc_resume", side_effect=lambda s, f, p, pos: orig_req_resume(s, f, p, pos, timeout=0.4)), \
                 patch.object(app, "get_settings", return_value={"libraryPath": str(self.lib_dir), "format": "m4b", "irc": irc_cfg}), \
                 patch.object(app, "_verify_audio", return_value=True):
                with self.assertRaises(RuntimeError):
                    app._download_irc(app.get_download(dl_id))
                app._download_irc(app.get_download(dl_id))
            out = self.lib_dir / "DCC Author" / "No Resume Book" / "No Resume Book.m4b"
            self.assertEqual(_sha256(out.read_bytes()), _sha256(payload))
            self.assertEqual(state["bytes_sent"], [20_000, 48_000])
        finally:
            stop_ev.set()
            with client._conn_lock:
                client._close_locked()
            irc_srv.close()
            t.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
