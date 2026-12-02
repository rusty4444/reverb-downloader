"""Actionable queue errors and safe torrent diagnostics."""
import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('reverb_errors', Path(__file__).resolve().parents[1] / 'app.py')
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
spec.loader.exec_module(app)


class DownloadErrorTests(unittest.TestCase):
    def test_exit_codes_are_actionable(self):
        expected = {2: 'torrent_timeout', 3: 'source_missing', 6: 'network', 7: 'torrent_interrupted', 9: 'disk_full', 19: 'dns', 24: 'source_auth', 25: 'torrent_invalid', 26: 'torrent_invalid', 27: 'magnet_invalid', 28: 'torrent_client_config', 32: 'torrent_integrity'}
        for code, kind in expected.items():
            with self.subTest(code=code):
                e = app._aria2_failure(code, ['If there are any errors, then see the log file.'])
                self.assertEqual(e.code, kind)
                self.assertTrue(e.hint)
                self.assertNotIn('see the log file', str(e))

    def test_root_error_not_boilerplate(self):
        e = app._aria2_failure(1, ['[ERROR] Failed to bind a socket', 'Exception: errorCode=1 Address already in use', 'If there are any errors, then see the log file.'])
        self.assertEqual(e.code, 'torrent_port')
        self.assertIn('Address already in use', e.diagnostic)
        self.assertNotIn('see the log file', e.diagnostic)

    def test_metadata_and_swarm_timeouts_are_distinct(self):
        self.assertEqual(app._aria2_failure(2, metadata=True).code, 'torrent_metadata_timeout')
        e = app._aria2_failure(2, peers=0)
        self.assertEqual(e.code, 'torrent_no_peers')
        self.assertIn('does not prove', e.hint)

    def test_diagnostic_redacts_private_urls_and_tokens(self):
        text = 'HTTP error GET https://cdn.example/file?token=PRIVATE magnet:?xt=SECRET apiKey=PRIVATE password=PRIVATE'
        safe = app._safe_download_diagnostic(text)
        self.assertNotIn('PRIVATE', safe)
        self.assertNotIn('SECRET', safe)
        self.assertLessEqual(len(safe), 600)

    def test_phase_and_storage_errors(self):
        d = app._download_failure_fields(RuntimeError('ffmpeg exited 1'), {'status': 'converting'})
        self.assertEqual(d['error_code'], 'conversion_failed')
        self.assertEqual(d['detail'], 'Failed during conversion')
        d = app._download_failure_fields(OSError(28, 'No space left on device'), {})
        self.assertEqual(d['error_code'], 'disk_full')
        self.assertEqual(d['error_retryable'], 0)

    def test_silent_torrent_client_times_out_and_is_reaped(self):
        import subprocess
        import sys
        import time
        processes = []
        real_popen = subprocess.Popen
        def spawn(*args, **kwargs):
            proc = real_popen(*args, **kwargs)
            processes.append(proc)
            return proc
        with tempfile.TemporaryDirectory() as td, \
             patch.object(app, '_aria2_build_cmd', return_value=[sys.executable, '-c', 'import time; time.sleep(20)']), \
             patch.object(app, '_TORRENT_METADATA_TIMEOUT', .05), \
             patch.object(app, 'update_download'), \
             patch.object(app.subprocess, 'Popen', side_effect=spawn):
            start = time.monotonic()
            with self.assertRaises(app.DownloadFailure) as caught:
                app._aria2_download({'id': 'silent'}, 'magnet:?xt=urn:btih:test', Path(td))
            self.assertEqual(caught.exception.code, 'torrent_metadata_timeout')
            self.assertLess(time.monotonic() - start, 5)
            self.assertTrue(processes)
            self.assertTrue(all(p.poll() is not None for p in processes))

    def test_worker_persists_error_contract_in_real_sqlite(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with patch.object(app, 'CONFIG_DIR', root), \
                 patch.object(app, 'DB_PATH', root / 'reverb.db'), \
                 patch.object(app, 'COVERS_DIR', root / 'covers'), \
                 patch.object(app, 'TEMP_DIR', root / 'temp'):
                app.init_db()
                job_id = app.create_download({'source': 'librivox', 'source_id': 'fixture', 'title': 'Fixture', 'author': 'Test Author', 'format': 'mp3'})
                failure = app.DownloadFailure('dns', 'DNS failed.', 'Check DNS and Retry.', True, 'https://example.org/?token=PRIVATE')
                with patch.object(app, '_download_librivox', side_effect=failure):
                    app.process_download(job_id)
                row = app.get_download(job_id)
                self.assertEqual(row['status'], 'failed')
                self.assertEqual(row['error_code'], 'dns')
                self.assertEqual(row['error_hint'], 'Check DNS and Retry.')
                self.assertEqual(row['error_retryable'], 1)
                self.assertNotIn('PRIVATE', row['error_diagnostic'])

    @unittest.skipUnless(shutil.which('aria2c'), 'aria2c required')
    def test_real_aria2_invalid_torrent(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            torrent = root / 'invalid.torrent'
            torrent.write_bytes(b'This is not a torrent')
            dest = root / 'payload'
            dest.mkdir()
            with patch.object(app, 'update_download'):
                with self.assertRaises(app.DownloadFailure) as caught:
                    app._aria2_download({'id': 'invalidtorrent'}, str(torrent), dest)
            self.assertEqual(caught.exception.code, 'torrent_invalid')
            self.assertIn('valid torrent', str(caught.exception))
            self.assertNotIn('see the log file', caught.exception.diagnostic)


if __name__ == '__main__':
    unittest.main()
