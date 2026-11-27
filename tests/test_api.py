#!/usr/bin/env python3
"""Phase 1 单元测试: 覆盖 Protobuf 解析、快照读取、交叉筛选、Subagent 模式及边界容错。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app" / "node"))

import api  # noqa: E402


# ---------------------------------------------------------------------------
# Protobuf 编码辅助函数 (用于构造测试夹具)
# ---------------------------------------------------------------------------

def pb_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def pb_field_int(fn: int, val: int) -> bytes:
    return pb_varint((fn << 3) | 0) + pb_varint(val)


def pb_field_bytes(fn: int, val: bytes) -> bytes:
    return pb_varint((fn << 3) | 2) + pb_varint(len(val)) + val


def pb_field_str(fn: int, val: str) -> bytes:
    return pb_field_bytes(fn, val.encode("utf-8"))


def make_gen_metadata_blob(
    *,
    inp: int = 100,
    outp: int = 50,
    content: int = 30,
    thinking: int = 20,
    cr: int = 400,
    ts_sec: int = 1794630000,
    ts_nanos: int = 500_000_000,
    context_limit: int = 256000,
    dur_sec: int = 2,
    dur_nanos: int = 500_000_000,
    ttft_sec: int = 0,
    ttft_nanos: int = 250_000_000,
    model: str = "gemini-4-hydrogen-high",
    kvs: dict[str, str] | None = None,
) -> bytes:
    f4 = (
        pb_field_int(2, inp)
        + pb_field_int(3, outp)
        + (pb_field_int(5, cr) if cr else b"")
        + (pb_field_int(9, content) if content else b"")
        + (pb_field_int(10, thinking) if thinking else b"")
    )
    ts_msg = pb_field_int(1, ts_sec) + pb_field_int(2, ts_nanos)
    ctx_msg = pb_field_int(1, inp + cr) + pb_field_int(4, context_limit)
    f9 = pb_field_bytes(4, ts_msg) + pb_field_bytes(10, ctx_msg)
    f11 = (pb_field_int(1, dur_sec) if dur_sec else b"") + (pb_field_int(2, dur_nanos) if dur_nanos else b"")
    f12 = (pb_field_int(1, ttft_sec) if ttft_sec else b"") + (pb_field_int(2, ttft_nanos) if ttft_nanos else b"")

    f1 = (
        pb_field_bytes(4, f4)
        + pb_field_bytes(9, f9)
        + pb_field_bytes(11, f11)
        + pb_field_bytes(12, f12)
        + pb_field_str(21, model)
    )
    for k, v in (kvs or {}).items():
        kv = pb_field_str(1, k) + pb_field_str(2, v)
        f1 += pb_field_bytes(20, kv)

    return pb_field_bytes(1, f1)


def create_session_db(path: Path, blobs: list[bytes]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path))
    con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB, size INTEGER DEFAULT 0)")
    for idx, blob in enumerate(blobs):
        con.execute("INSERT INTO gen_metadata (idx, data, size) VALUES (?, ?, ?)", (idx, blob, len(blob)))
    con.commit()
    con.close()


class TestApiBackend(unittest.TestCase):
    def test_decode_gen_metadata_and_error_skip(self) -> None:
        blob = make_gen_metadata_blob(
            inp=1200,
            outp=300,
            content=180,
            thinking=120,
            cr=4800,
            ts_sec=1794630000,
            ts_nanos=250_000_000,
            dur_sec=3,
            dur_nanos=200_000_000,
            ttft_sec=0,
            ttft_nanos=410_000_000,
            model="gemini-3.8-flash-high",
            kvs={"request_id": "req-1", "last_step_index": "4"},
        )
        d = api.decode_gen_metadata(blob)
        self.assertIsNotNone(d)
        assert d is not None
        self.assertEqual(d["inp"], 1200)
        self.assertEqual(d["outp"], 300)
        self.assertEqual(d["content"], 180)
        self.assertEqual(d["thinking"], 120)
        self.assertEqual(d["cr"], 4800)
        self.assertEqual(d["ts"], 1794630000250)
        self.assertEqual(d["dur_ms"], 3200)
        self.assertEqual(d["ttft_ms"], 410)
        self.assertEqual(d["context_limit"], 256000)
        self.assertEqual(d["model"], "gemini-3.8-flash-high")
        self.assertEqual(d["kvs"]["last_step_index"], "4")

        # 顶层无 Field 1 的错误载荷应返回 None 跳过
        err_blob = pb_field_str(4, "doRequest: error sending request")
        self.assertIsNone(api.decode_gen_metadata(err_blob))
        self.assertIsNone(api.decode_gen_metadata(b""))

    def test_end_to_end_aggregation_filters_and_subagents(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now_sec = int(time.time()) - 120

            # 主会话 s1
            s1 = "11111111-1111-1111-1111-111111111111"
            create_session_db(
                root / "conversations" / f"{s1}.db",
                [
                    make_gen_metadata_blob(
                        inp=1000,
                        outp=200,
                        content=120,
                        thinking=80,
                        cr=3000,
                        ts_sec=now_sec,
                        dur_sec=2,
                        dur_nanos=0,
                        ttft_nanos=300_000_000,
                        model="gemini-4-hydrogen-high",
                        kvs={"request_id": f"{s1}-0", "last_step_index": "0"},
                    ),
                    # 重复 request_id 应被去重
                    make_gen_metadata_blob(
                        inp=1000,
                        outp=200,
                        content=120,
                        thinking=80,
                        cr=3000,
                        ts_sec=now_sec + 1,
                        model="gemini-4-hydrogen-high",
                        kvs={"request_id": f"{s1}-0", "last_step_index": "0"},
                    ),
                ],
            )
            (root / "conversations" / f"{s1}.meta").write_text(
                json.dumps({"cwd": r"D:\Workspace\demo-proj"}), encoding="utf-8"
            )
            tdir = root / "brain" / s1 / ".system_generated" / "logs"
            tdir.mkdir(parents=True)
            (tdir / "transcript_full.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "step_index": 0,
                                "type": "USER_INPUT",
                                "content": "<USER_REQUEST>\n实现登录模块\n</USER_REQUEST>",
                            }
                        ),
                        json.dumps(
                            {
                                "step_index": 1,
                                "type": "PLANNER_RESPONSE",
                                "tool_calls": [{"name": "run_command"}, {"name": "view_file"}],
                            }
                        ),
                    ]
                ),
                encoding="utf-8",
            )

            # 子智能体 sub1 (位于 subagents/<s1>/ 下, 无 .meta, 应继承工作区)
            sub1 = "subagent-aaaa"
            create_session_db(
                root / "conversations" / "subagents" / s1 / f"{sub1}.db",
                [
                    make_gen_metadata_blob(
                        inp=500,
                        outp=100,
                        content=60,
                        thinking=40,
                        cr=500,
                        ts_sec=now_sec + 10,
                        dur_sec=1,
                        dur_nanos=0,
                        ttft_nanos=200_000_000,
                        model="gemini-3.8-flash-high",
                        kvs={
                            "request_id": f"{sub1}-0",
                            "last_step_index": "0",
                            "parent_cascade_id": s1,
                            "root_cascade_id": s1,
                            "subagent_type": "research",
                        },
                    )
                ],
            )

            # 空库 s_empty (0 行 gen_metadata)
            create_session_db(root / "conversations" / "empty-sess.db", [])

            # 1) 默认 separate 模式
            p_sep = api.build_payload([root], "all", subagent_mode="separate")
            self.assertEqual(p_sep["overview"]["calls"], 2)
            self.assertEqual(p_sep["overview"]["sessions"], 2)
            self.assertEqual(p_sep["overview"]["input_tokens"], 1500)
            self.assertEqual(p_sep["overview"]["output_tokens"], 300)
            self.assertEqual(p_sep["overview"]["thinking_tokens"], 120)
            self.assertEqual(p_sep["overview"]["cache_read_tokens"], 3500)
            self.assertEqual(p_sep["overview"]["subagent_calls"], 1)
            self.assertEqual(p_sep["overview"]["subagent_tokens"], 1100)
            self.assertEqual(p_sep["projects"][0]["name"], "demo-proj")
            self.assertEqual(p_sep["projects"][0]["calls"], 2)
            self.assertEqual({t["tool"]: t["calls"] for t in p_sep["tools"]}, {"run_command": 1, "view_file": 1})
            self.assertIsNotNone(p_sep["active_context"])
            self.assertEqual(p_sep["active_context"]["context_used"], 4000)

            # 2) merge 模式 (子智能体并入主会话)
            p_merge = api.build_payload([root], "all", subagent_mode="merge")
            self.assertEqual(p_merge["overview"]["calls"], 2)
            self.assertEqual(p_merge["overview"]["sessions"], 1)
            self.assertEqual(p_merge["available_sessions"][0]["session_id"], s1)

            # 3) exclude 模式 (排除子智能体)
            p_excl = api.build_payload([root], "all", subagent_mode="exclude")
            self.assertEqual(p_excl["overview"]["calls"], 1)
            self.assertEqual(p_excl["overview"]["subagent_calls"], 0)

            # 4) 交叉筛选: 选中 gemini-3.8-flash-high 时, 会话列表收敛到 sub1, 但模型列表仍保留全量
            p_cross = api.build_payload([root], "all", models_filter=["gemini-3.8-flash-high"])
            self.assertEqual(p_cross["overview"]["calls"], 1)
            self.assertEqual(len(p_cross["available_sessions"]), 1)
            self.assertEqual(p_cross["available_sessions"][0]["session_id"], sub1)
            self.assertEqual(len(p_cross["available_models"]), 2)

            # 5) 显式空选 (__none__): 模型空选时仍保留全部模型清单; 会话空选时仍保留全部会话清单
            p_none_m = api.build_payload([root], "all", models_filter=[], sessions_filter=None)
            self.assertEqual(p_none_m["overview"]["calls"], 0)
            self.assertEqual(len(p_none_m["available_models"]), 2)
            self.assertEqual(len(p_none_m["available_sessions"]), 0)

            p_none_s = api.build_payload([root], "all", models_filter=None, sessions_filter=[])
            self.assertEqual(p_none_s["overview"]["calls"], 0)
            self.assertEqual(len(p_none_s["available_models"]), 0)
            self.assertEqual(len(p_none_s["available_sessions"]), 2)

    def test_cli_invocation_and_error_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "nonexistent"
            proc = subprocess.run(
                [sys.executable, str(ROOT / "app" / "node" / "api.py"), "--data-dir", str(missing)],
                capture_output=True,
                text=True,
                encoding="utf-8",
            )
            self.assertEqual(proc.returncode, 1)
            err = json.loads(proc.stdout)
            self.assertIn("error", err)

    def test_utf8_stdout_without_pythonutf8_and_summary_db(self) -> None:
        import os
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sid = "22222222-2222-2222-2222-222222222222"
            create_session_db(
                root / "conversations" / f"{sid}.db",
                [make_gen_metadata_blob(kvs={"request_id": f"{sid}-0"})],
            )
            sum_db = root / "conversation_summaries.db"
            con = sqlite3.connect(str(sum_db))
            con.execute(
                "CREATE TABLE conversation_summaries "
                "(conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT)"
            )
            con.execute(
                "INSERT INTO conversation_summaries VALUES (?, ?, ?)",
                (sid, "中文测试标题", json.dumps(["file:///D:/Work/utf8-proj"])),
            )
            con.commit()
            con.close()

            env = dict(os.environ)
            env.pop("PYTHONUTF8", None)
            env.pop("PYTHONIOENCODING", None)
            proc = subprocess.run(
                [sys.executable, str(ROOT / "app" / "node" / "api.py"), "--data-dir", str(root)],
                capture_output=True,
                env=env,
            )
            self.assertEqual(proc.returncode, 0)
            payload = json.loads(proc.stdout.decode("utf-8"))
            self.assertEqual(payload["available_sessions"][0]["title"], "中文测试标题")
            self.assertEqual(payload["projects"][0]["name"], "utf8-proj")

    def test_default_source_is_ide(self) -> None:
        import os

        old_agy = os.environ.pop("AGY_DATA_DIR", None)
        try:
            self.assertEqual(api.DEFAULT_SOURCE, "ide")
            self.assertNotIn("t3", api.SOURCE_DIRS)
            self.assertEqual(api.default_data_dir(), Path.home() / ".gemini" / "antigravity")
            self.assertEqual(api.resolve_data_dirs([]), [Path.home() / ".gemini" / "antigravity"])
        finally:
            if old_agy is not None:
                os.environ["AGY_DATA_DIR"] = old_agy


if __name__ == "__main__":
    unittest.main()
