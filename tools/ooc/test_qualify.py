"""Focused tests for qualification status publication, independent of models."""
import ctypes
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from qualify import save


class PublicationTests(unittest.TestCase):
    def test_transient_windows_sharing_failure_preserves_json(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "status.json"
            save(path, {"old": True})
            replace = os.replace
            calls = []
            def blocked_once(source, destination):
                calls.append(1)
                if len(calls) == 1:
                    self.assertEqual(json.loads(path.read_text()), {"old": True})
                    error = PermissionError("sharing conflict")
                    error.winerror = 32
                    raise error
                replace(source, destination)
            with patch("qualify.os.replace", side_effect=blocked_once), patch("qualify.time.sleep"):
                save(path, {"new": [1, 2, 3]})
            self.assertEqual(len(calls), 2)
            self.assertEqual(json.loads(path.read_text()), {"new": [1, 2, 3]})
            self.assertFalse(path.with_name("status.json.new").exists())

    def test_permanent_failure_is_bounded_and_retains_old_and_temporary(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "status.json"
            save(path, {"old": True})
            error = PermissionError("persistent access denial")
            error.winerror = 5
            with patch("qualify.os.replace", side_effect=error) as replace, patch("qualify.time.sleep") as sleep:
                with self.assertRaises(PermissionError):
                    save(path, {"new": True})
            self.assertEqual(replace.call_count, 51)
            self.assertEqual(sleep.call_count, 50)
            self.assertEqual(json.loads(path.read_text()), {"old": True})
            self.assertEqual(json.loads(path.with_name("status.json.new").read_text()), {"new": True})

    def test_other_io_errors_are_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "status.json"
            with patch("qualify.os.replace", side_effect=OSError("disk failure")) as replace, patch("qualify.time.sleep") as sleep:
                with self.assertRaises(OSError):
                    save(path, {"new": True})
            self.assertEqual(replace.call_count, 1)
            sleep.assert_not_called()

    @unittest.skipUnless(os.name == "nt", "Windows file sharing semantics")
    def test_real_windows_reader_releases_replacement(self):
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateFileW.argtypes = [ctypes.c_wchar_p, ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p,
                                      ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p]
        kernel.CreateFileW.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "status.json"
            save(path, {"old": True})
            handle = kernel.CreateFileW(str(path), 0x80000000, 3, None, 3, 0x80, None)
            self.assertNotEqual(handle, ctypes.c_void_p(-1).value)
            timer = threading.Timer(0.25, lambda: kernel.CloseHandle(handle))
            timer.start()
            try:
                save(path, {"new": True})
            finally:
                timer.join()
            self.assertEqual(json.loads(path.read_text()), {"new": True})


if __name__ == "__main__":
    unittest.main()
