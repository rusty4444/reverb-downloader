"""Regression cases from the independent resumable-download safety review."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import unittest
from unittest.mock import patch
import zipfile

from test_resumable_downloads import app, _IsolatedEnvMixin


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'ffmpeg/ffprobe required')
class PlacementSafetyTests(_IsolatedEnvMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.fixture = self.root / 'fixture.m4b'
        subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'anullsrc=r=22050:cl=mono', '-t', '0.1', '-c:a', 'aac', str(self.fixture)], check=True)

    def setup_job(self, title):
        job = app.create_download({'source': 'magnet', 'source_id': title, 'title': title, 'author': 'Test Author', 'audio_url': 'magnet:?xt=urn:btih:' + 'a' * 40, 'format': 'mp3'})
        workspace = app._dl_workspace(job)
        payload = workspace / 'bt'
        payload.mkdir(parents=True)
        app._update_dl_state(workspace, transfer_complete=True, payload_dir='bt')
        return job, workspace, payload

    def test_mixed_loose_and_archived_books_are_all_placed(self):
        for ext in ('zip', 'zab'):
            with self.subTest(ext=ext):
                job, workspace, payload = self.setup_job('Mixed ' + ext)
                shutil.copy2(self.fixture, payload / ('Loose ' + ext + '.m4b'))
                with zipfile.ZipFile(payload / ('Packed ' + ext + '.' + ext), 'w') as archive:
                    archive.write(self.fixture, 'Packed Book/Packed Book.m4b')
                app.process_download(job)
                row = app.get_download(job)
                self.assertEqual(row['status'], 'done', row['error'])
                manifest = json.loads(row['placed_files'])
                self.assertEqual(len(manifest), 2)
                self.assertTrue(all(Path(entry['path']).exists() for entry in manifest))
                self.assertFalse(workspace.exists())
                app.delete_download(job)
                self.assertTrue(all(not Path(entry['path']).exists() for entry in manifest))

    def test_archive_failure_does_not_discard_other_books_or_payload(self):
        job, workspace, payload = self.setup_job('Corrupt archive')
        shutil.copy2(self.fixture, payload / 'Loose Book.m4b')
        (payload / 'Bad.zip').write_bytes(b'not a ZIP')
        with patch.object(app.shutil, 'which', return_value=None):
            app.process_download(job)
        self.assertEqual(app.get_download(job)['status'], 'failed')
        self.assertTrue((payload / 'Bad.zip').exists())
        self.assertTrue((payload / 'Loose Book.m4b').exists())
        self.assertTrue(workspace.exists())

    def test_delete_failed_collection_removes_partial_outputs_only(self):
        job, workspace, payload = self.setup_job('Partial')
        for name in ('First', 'Second'):
            (payload / name).mkdir()
            shutil.copy2(self.fixture, payload / name / (name + '.m4b'))
        unrelated = self.lib_dir / 'Test Author' / 'Unrelated' / 'keep.txt'
        unrelated.parent.mkdir(parents=True)
        unrelated.write_text('do not delete')
        original = app._place_file_atomic
        def fail_second(src, dest):
            if 'Second' in str(dest):
                raise OSError('injected second-book placement failure')
            return original(src, dest)
        with patch.object(app, '_place_file_atomic', side_effect=fail_second):
            app.process_download(job)
        row = app.get_download(job)
        self.assertEqual(row['status'], 'failed')
        self.assertEqual(row['path'], '')
        manifest = json.loads(row['placed_files'])
        self.assertEqual(len(manifest), 1)
        self.assertTrue(Path(manifest[0]['path']).exists())
        app.delete_download(job)
        self.assertIsNone(app.get_download(job))
        self.assertFalse(Path(manifest[0]['path']).exists())
        self.assertTrue(unrelated.exists())
        self.assertFalse(workspace.exists())

    def test_failed_overwrite_restores_preexisting_file_on_delete(self):
        job, workspace, payload = self.setup_job('Restore')
        for name in ('First', 'Second'):
            (payload / name).mkdir()
            shutil.copy2(self.fixture, payload / name / (name + '.m4b'))
        previous = self.lib_dir / 'Test Author' / 'First' / 'First.m4b'
        previous.parent.mkdir(parents=True)
        previous.write_bytes(b'pre-existing library bytes')
        original = app._place_file_atomic
        def fail_second(src, dest):
            if 'Second' in str(dest):
                raise OSError('injected placement failure')
            return original(src, dest)
        with patch.object(app, '_place_file_atomic', side_effect=fail_second):
            app.process_download(job)
        self.assertNotEqual(previous.read_bytes(), b'pre-existing library bytes')
        app.delete_download(job)
        self.assertEqual(previous.read_bytes(), b'pre-existing library bytes')

    def test_delete_serializes_with_final_promotion_and_cleans_output(self):
        job, workspace, payload = self.setup_job('Promotion race')
        shutil.copy2(self.fixture, payload / 'book.m4b')
        entered, release, deleting, deleted = (threading.Event() for _ in range(4))
        replace = os.replace
        problems = []
        def held_replace(src, dest):
            if str(self.lib_dir) in str(dest):
                entered.set()
                if not release.wait(10):
                    raise AssertionError('promotion barrier was not released')
            return replace(src, dest)
        def delete():
            deleting.set()
            try:
                app.delete_download(job)
            except Exception as exc:
                problems.append(exc)
            finally:
                deleted.set()
        with patch.object(app.os, 'replace', side_effect=held_replace):
            app.enqueue_download(job)
            self.assertTrue(entered.wait(10))
            with app._dl_lock:
                ctrl = app._dl_active[job]
            thread = threading.Thread(target=delete)
            thread.start()
            try:
                self.assertTrue(deleting.wait(5))
                self.assertFalse(deleted.is_set())
            finally:
                release.set()
                self.assertTrue(deleted.wait(10))
                self.assertTrue(ctrl.done_event.wait(10))
                thread.join(timeout=5)
        self.assertFalse(problems)
        self.assertIsNone(app.get_download(job))
        self.assertFalse(list(self.lib_dir.rglob('*.m4b')))
        self.assertFalse(workspace.exists())


if __name__ == '__main__':
    unittest.main()
