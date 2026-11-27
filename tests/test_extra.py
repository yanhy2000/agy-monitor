#!/usr/bin/env python3
"""补充测试: 思考拆分归一化、缺失数据目录的 CLI 行为。"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_api import ROOT, api, create_session_db, make_gen_metadata_blob  # noqa: F401


def rec(model: str, outp: int, content: int, thinking: int) -> dict:
    return {"model": model, "outp": outp, "content": content, "thinking": thinking}


class TestThinkingSplitNormalize(unittest.TestCase):
    def test_unsplit_model_is_not_reported_as_all_thinking(self) -> None:
        # claude 类: 没有 F9, F10 == F3
        rows = [rec("claude-x", 235, 0, 235), rec("claude-x", 606, 0, 606)]
        api.normalize_thinking_split(rows)
        self.assertEqual([r["thinking"] for r in rows], [0, 0])
        self.assertEqual([r["content"] for r in rows], [235, 606])

    def test_real_split_model_is_untouched(self) -> None:
        # gemini 类: F9 + F10 == F3, 其中一条仅有思考 (调用工具, 无正文)
        rows = [rec("gemini-x", 262, 176, 86), rec("gemini-x", 100, 0, 100)]
        api.normalize_thinking_split(rows)
        self.assertEqual(rows[0]["thinking"], 86)
        self.assertEqual(rows[1], rec("gemini-x", 100, 0, 100))

    def test_models_are_judged_independently(self) -> None:
        rows = [rec("a", 50, 30, 20), rec("b", 40, 0, 40)]
        api.normalize_thinking_split(rows)
        self.assertEqual(rows[0]["thinking"], 20)
        self.assertEqual(rows[1]["thinking"], 0)
        self.assertEqual(rows[1]["content"], 40)


class TestCli(unittest.TestCase):
    def run_cli(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(ROOT / "app" / "node" / "api.py"), *args],
            capture_output=True,
            timeout=30,
        )

    def test_missing_data_dir_returns_json_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            res = self.run_cli("--data-dir", str(Path(tmp) / "nope"), "--range", "all")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("error", json.loads(res.stdout.decode("utf-8")))

    def test_corrupt_db_is_skipped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            conv = Path(tmp) / "conversations"
            conv.mkdir()
            (conv / "bad.db").write_bytes(b"this is not a sqlite database" * 20)
            create_session_db(conv / "good.db", [make_gen_metadata_blob(ts_sec=int(__import__("time").time()))])
            res = self.run_cli("--data-dir", tmp, "--range", "all")
        self.assertEqual(res.returncode, 0, res.stderr.decode("utf-8", "replace"))
        self.assertEqual(json.loads(res.stdout.decode("utf-8"))["overview"]["calls"], 1)


if __name__ == "__main__":
    unittest.main()
