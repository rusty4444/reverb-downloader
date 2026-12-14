"""Offline regression tests; no provider requests or library changes."""
import importlib.util
import json
from pathlib import Path
import sys
import threading
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

spec = importlib.util.spec_from_file_location("reverb", Path(__file__).resolve().parents[1] / "app.py")
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


def record(title="Dune", **kw):
    return dict(source="librivox", source_id="test", title=title, author="Frank Herbert", audio_url="", **kw)


class MediaFilterTests(unittest.TestCase):
    def test_reject_release_tags_and_extensions(self):
        tags = ["DVDRip", "DVD-Rip", "BDRip", "BRRip", "BluRay", "WEB-DL", "WEBRip", "HDTV", "XviD", "DivX", "x264", "H.265", "HEVC", "1080p", "2160p", "S01E01", "s01.e02", "1x02", "EPUB", "MOBI", "PDF", "AZW3", "CBZ", "ebook", "[AVI]", "AVI", "[LIT]", "MKV", "MP4"]
        extensions = ["avi", "mkv", "mp4", "mov", "wmv", "webm", "mpeg", "mpg", "m2ts", "ts", "vob", "epub", "pdf", "mobi", "azw3", "fb2", "lit", "rtf", "docx"]
        for tag in tags:
            for title in (f"Dune {tag}", f"Dune_{tag}_release.zip"):
                with self.subTest(title=title):
                    self.assertFalse(app.is_audiobook_candidate(record(title)))
        for ext in extensions:
            with self.subTest(ext=ext):
                self.assertFalse(app.is_audiobook_candidate(record(f"Dune.{ext}.zip")))

    def test_keep_audio_and_real_titles(self):
        for title in ["Dune", "Dune.mp3", "Dune.m4b", "Dune.m4a", "Dune.flac", "Dune Unabridged 64kbps.zip", "Lit: A Memoir", "The Moviegoer", "The Video Game", "Aviation", "A Christmas Carol", "Avi - The True Confessions of Charlotte Doyle.mp3", "Book 01 - Chapter 01", "Dune Complete Collection.rar"]:
            with self.subTest(title=title):
                self.assertTrue(app.is_audiobook_candidate(record(title)))
        self.assertTrue(app.is_audiobook_candidate(record(description="Includes a PDF companion. A story about HDTV.", cover_url="https://example.org/epub.jpg")))

    def test_filenames_and_targets(self):
        for field in ["filename", "file_name", "raw_title", "release_title"]:
            self.assertFalse(app.is_audiobook_candidate(record(**{field: "Dune.PDF.rar"})))
        for target in ["!Bot Dune.epub.zip", "https://example.org/Dune.avi?token=safe", "magnet:?xt=urn:btih:abc&dn=Dune%20S01E01", "https://example.org/Dune%2EPDF.zip"]:
            b = record()
            b["audio_url"] = target
            self.assertFalse(app.is_audiobook_candidate(b), target)
        b = record()
        b["audio_url"] = "https://pdf.example.org/audio.mp3?token=pdf"
        self.assertTrue(app.is_audiobook_candidate(b))

    def test_indexer_filters_before_limit(self):
        bad = app._indexer_native_record("knaben", "bad", "Dune DVDRip", "", seeders=100)
        good = app._indexer_native_record("knaben", "good", "Dune MP3", "", seeders=1)
        with patch.object(app, "get_settings", return_value={}):
            self.assertEqual([b["source_id"] for b in app._indexer_finalize([bad, good], 1, "knaben", {})], ["good"])

    def test_irc_filters_even_without_audio_only(self):
        txt = "!Bot Dune.PDF.zip ::INFO:: 200MB\n!Bot Dune.S01E01.zip ::INFO:: 300MB\n!Bot Dune.mp3 ::INFO:: 100MB"
        rows = app._parse_irc_search_text(txt)
        with patch.object(app, "get_settings", return_value={"irc": {"audioOnly": False}}), patch.object(app, "_irc_search_fetch", return_value=rows):
            self.assertEqual(len(app.search_irc("Dune")), 1)

    def test_discover_filters(self):
        with patch.object(app, "get_settings", return_value={"sources": {"librivox": True}}), patch.object(app, "owned_index", return_value=None), patch.object(app, "discover_librivox", return_value=[record("Dune EPUB"), record()]):
            result = app.build_discover_response(view="popular", source="librivox")
            self.assertEqual([b["title"] for b in result["shelves"][0]["books"]], ["Dune"])

    def test_http_search_and_download_guard(self):
        settings = {"sources": {"librivox": True}, "torbox": {}}
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = "http://127.0.0.1:%d" % server.server_port
        try:
            with patch.object(app, "auth_required", return_value=False), patch.object(app, "get_settings", return_value=settings), patch.object(app, "owned_index", return_value=None), patch.object(app, "search_librivox", return_value=[record("Dune EPUB"), record()]), patch.object(app, "create_download") as create:
                for method in ("GET", "POST"):
                    req = urllib.request.Request(base + "/api/search?q=Dune&source=librivox", method=method)
                    if method == "POST":
                        req.data = json.dumps({"q": "Dune", "source": "librivox"}).encode()
                        req.add_header("Content-Type", "application/json")
                    with urllib.request.urlopen(req) as response:
                        self.assertEqual([b["title"] for b in json.load(response)["books"]], ["Dune"])
                req = urllib.request.Request(base + "/api/downloads", data=json.dumps(record("Dune S01E01")).encode(), headers={"Content-Type": "application/json"})
                with self.assertRaises(urllib.error.HTTPError) as caught:
                    urllib.request.urlopen(req)
                self.assertEqual(caught.exception.code, 400)
                create.assert_not_called()
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_cross_site_writes_refused(self):
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        host = "127.0.0.1:%d" % server.server_port
        base = "http://" + host
        body = json.dumps(record()).encode()
        try:
            with patch.object(app, "auth_required", return_value=False), patch.object(app, "create_download") as create:
                cases = [
                    ("POST", {"Origin": "https://evil.example", "Content-Type": "text/plain"}),
                    ("POST", {"Origin": "null"}),
                    ("POST", {"Sec-Fetch-Site": "cross-site"}),
                    ("DELETE", {"Origin": "https://evil.example"}),
                ]
                for method, headers in cases:
                    with self.subTest(method=method, headers=headers):
                        req = urllib.request.Request(base + "/api/downloads", data=body if method == "POST" else None, headers=headers, method=method)
                        with self.assertRaises(urllib.error.HTTPError) as caught:
                            urllib.request.urlopen(req)
                        self.assertEqual(caught.exception.code, 403)
                create.assert_not_called()
                for headers in ({}, {"Origin": base}, {"Sec-Fetch-Site": "same-origin", "Origin": "https://reverb.example"}, {"Origin": "https://reverb.example", "X-Forwarded-Host": "reverb.example"}):
                    with self.subTest(headers=headers):
                        req = urllib.request.Request(base + "/api/search/jobs", data=b"{}", headers={"Content-Type": "application/json", **headers}, method="POST")
                        with self.assertRaises(urllib.error.HTTPError) as caught:
                            urllib.request.urlopen(req)
                        self.assertNotEqual(caught.exception.code, 403)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == "__main__":
    unittest.main()
