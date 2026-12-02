"""Cancellation ownership must reach encoder pool threads and subprocess termination."""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('reverb_control', Path(__file__).resolve().parents[1] / 'app.py')
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
spec.loader.exec_module(app)


class ConversionControlTests(unittest.TestCase):
    def test_pool_threads_inherit_exact_download_owner(self):
        ctrl = app._DownloadControl('pool')
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for idx in range(2):
                (root / f'seg_{idx:03d}.mp3').write_bytes(b'fixture')
            observed = []
            def encode(cmd, **kwargs):
                observed.append(app._current_ctrl())
                Path(cmd[-1]).write_bytes(b'encoded')
                return 0, ''
            app._dl_tls.ctrl = ctrl
            try:
                with patch.object(app.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)), \
                     patch.object(app, '_run_ffmpeg_with_progress', side_effect=encode), \
                     patch.object(app, '_probe_duration', return_value=300):
                    files = app._encode_chunks_parallel(root / 'input.mp3', 600, 128, root)
                self.assertEqual(len(files), 2)
                self.assertEqual(observed, [ctrl, ctrl])
            finally:
                app._dl_tls.ctrl = None

    def test_cancelled_encoder_is_joined_before_ownership_release(self):
        ctrl = app._DownloadControl('subprocess')
        started = threading.Event()
        finished = threading.Event()
        processes, outcomes = [], []
        original = subprocess.Popen
        def spawn(*args, **kwargs):
            proc = original(*args, **kwargs)
            processes.append(proc)
            started.set()
            return proc
        with tempfile.TemporaryDirectory() as td:
            script = Path(td) / 'fake-ffmpeg'
            script.write_text(f'#!{sys.executable}\nimport time\ntime.sleep(30)\n')
            script.chmod(0o700)
            def worker():
                app._dl_tls.ctrl = ctrl
                try:
                    app._run_ffmpeg_with_progress([str(script)])
                except app._DownloadCancelled:
                    outcomes.append('cancelled')
                finally:
                    app._dl_tls.ctrl = None
                    finished.set()
            with patch.object(app.subprocess, 'Popen', side_effect=spawn):
                thread = threading.Thread(target=worker)
                thread.start()
                try:
                    self.assertTrue(started.wait(5))
                    ctrl.cancel()
                    self.assertTrue(finished.wait(10))
                    self.assertTrue(all(p.poll() is not None for p in processes))
                    self.assertFalse(ctrl._procs)
                    self.assertEqual(outcomes, ['cancelled'])
                finally:
                    ctrl.cancel()
                    ctrl.force_kill_procs()
                    thread.join(timeout=10)


if __name__ == '__main__':
    unittest.main()
