"""Release-safety tests for default paths and developer-machine literals.

These tests cover the B-01 remediation: default locations derive from the
current user's home directory, the documented environment override still wins,
and public files contain no developer-machine absolute paths.
"""

from __future__ import annotations

import os
import re
import tempfile
import unittest
from pathlib import Path

from seednode import mve05, mve06

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PUBLIC_DIRS = ("seednode", "tests")


def _public_files() -> list[Path]:
    files = [p for name in PUBLIC_DIRS for p in (PROJECT_ROOT / name).rglob("*.py")]
    for name in ("README.md", "ARCHITECTURE.md", "EXPERIMENTS.md", "LIMITATIONS.md",
                 "CONTRIBUTING.md", "SECURITY.md", "CHANGELOG.md", "pyproject.toml",
                 ".gitignore"):
        path = PROJECT_ROOT / name
        if path.is_file():
            files.append(path)
    return sorted(files)


class ReleasePathTests(unittest.TestCase):
    def test_default_key_file_derives_from_current_user_home(self) -> None:
        expected = Path.home() / ".seed-node" / "model.key"
        self.assertEqual(mve05.DEFAULT_KEY_FILE, expected)
        self.assertTrue(mve05.DEFAULT_KEY_FILE.is_absolute())

    def test_default_node_home_derives_from_current_user_home(self) -> None:
        expected = Path.home() / ".seed-node" / "mve06"
        self.assertEqual(mve06.DEFAULT_HOME, expected)

    def test_key_file_env_override_still_wins(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            key_path = Path(tmp) / "dummy.key"
            key_path.write_text("dummy-test-value", encoding="utf-8")
            old = os.environ.get("SEED_MODEL_KEY_FILE")
            os.environ["SEED_MODEL_KEY_FILE"] = str(key_path)
            try:
                adapter = mve05.DeepSeekModelAdapter()
                self.assertEqual(adapter._key(), "dummy-test-value")
            finally:
                if old is None:
                    os.environ.pop("SEED_MODEL_KEY_FILE", None)
                else:
                    os.environ["SEED_MODEL_KEY_FILE"] = old

    def test_public_files_contain_no_developer_machine_paths(self) -> None:
        # Build patterns dynamically so this test file does not itself contain
        # the literal strings it is scanning for.
        user_pattern = re.compile("leo" + r"\.liu", re.IGNORECASE)
        workspace_pattern = re.compile("SEED" + r"\s*工作区")
        drive_user_pattern = re.compile(r"[A-Za-z]:\\Users\\[^<>\s\"']+")
        for path in _public_files():
            text = path.read_text(encoding="utf-8")
            self.assertIsNone(user_pattern.search(text), path)
            self.assertIsNone(workspace_pattern.search(text), path)
            self.assertIsNone(drive_user_pattern.search(text), path)


if __name__ == "__main__":
    unittest.main()
