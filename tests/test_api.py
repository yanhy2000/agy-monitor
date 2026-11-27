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

    def test_default_source_is_ide_and_t3_title_cleaning(self) -> None:
        import os

        old_agy = os.environ.pop("AGY_DATA_DIR", None)
        old_t3 = os.environ.pop("T3_USERDATA_DIR", None)
        try:
            self.assertEqual(api.DEFAULT_SOURCE, "ide")
            self.assertEqual(api.default_data_dir(), Path.home() / ".gemini" / "antigravity")
            self.assertEqual(api.resolve_data_dirs([]), [Path.home() / ".gemini" / "antigravity"])
            self.assertEqual(api.resolve_data_dirs([], "t3"), [Path.home() / ".t3" / "userdata"])
        finally:
            if old_agy is not None:
                os.environ["AGY_DATA_DIR"] = old_agy
            if old_t3 is not None:
                os.environ["T3_USERDATA_DIR"] = old_t3

        wrapped = (
            "<USER_REQUEST>\n"
            "<t3_code_instructions>\n## T3 Code interaction mode: Default\n</t3_code_instructions>\n"
            "<user_request>\n请帮我添加 T3 Code 统计支持\n</user_request>"
            "<runtime_info>running in T3 Code</runtime_info>\n"
            "</USER_REQUEST>"
        )
        self.assertEqual(api.clean_user_title(wrapped), "请帮我添加 T3 Code 统计支持")

    def test_t3_userdata_enrichment_dedup_and_cross_provider_subagents(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t3_userdata = Path(tmp) / ".t3" / "userdata"
            agy_acp = (
                t3_userdata
                / "providers"
                / "antigravity"
                / "ac0a3dfd6dddb20962cecff6ee5fe65e19d3923be20e52c5ab52ff877f7e4c32"
                / "antigravity-acp"
            )
            now_sec = int(time.time()) - 300
            native_sid = "aaaaaaaa-1111-2222-3333-444444444444"
            t3_main_tid = "bbbbbbbb-1111-2222-3333-444444444444"
            t3_sub_tid = "thread:delegated-task:sub-opencode-1"
            t3_oc_tid = "cccccccc-1111-2222-3333-444444444444"
            proj_id = "proj-1"

            # 1) T3 内嵌的 Antigravity ACP 会话库
            create_session_db(
                agy_acp / "conversations" / f"{native_sid}.db",
                [
                    make_gen_metadata_blob(
                        inp=1500,
                        outp=400,
                        content=250,
                        thinking=150,
                        cr=6000,
                        ts_sec=now_sec,
                        dur_sec=4,
                        dur_nanos=0,
                        ttft_nanos=350_000_000,
                        model="Gemini 4 Carbon (Medium)",
                        kvs={"request_id": f"{native_sid}-0", "last_step_index": "0"},
                    )
                ],
            )
            # conversation_summaries 中是英文标题与临时目录, 应被 statev2.sqlite 的项目与中文标题覆盖
            sum_db = agy_acp / "conversation_summaries.db"
            con_s = sqlite3.connect(str(sum_db))
            con_s.execute(
                "CREATE TABLE conversation_summaries "
                "(conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT)"
            )
            con_s.execute(
                "INSERT INTO conversation_summaries VALUES (?, ?, ?)",
                (native_sid, "English Fallback Title", json.dumps(["file:///C:/Temp/scratch-wt"])),
            )
            con_s.commit()
            con_s.close()

            # 2) T3 statev2.sqlite (含项目、Antigravity 映射、跨 provider 子代理、独立 OpenCode 会话)
            state_db = t3_userdata / "statev2.sqlite"
            con = sqlite3.connect(str(state_db))
            con.executescript(
                """
                CREATE TABLE projection_projects (
                    project_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    workspace_root TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_threads (
                    thread_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    default_provider TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_provider_threads (
                    provider_thread_id TEXT PRIMARY KEY,
                    thread_id TEXT,
                    provider TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_subagents (
                    subagent_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    driver TEXT,
                    child_thread_id TEXT,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_provider_turns (
                    provider_turn_id TEXT PRIMARY KEY,
                    thread_id TEXT,
                    provider_thread_id TEXT,
                    ordinal INTEGER,
                    started_at TEXT,
                    completed_at TEXT,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_turn_items (
                    turn_item_id TEXT PRIMARY KEY,
                    provider_turn_id TEXT,
                    ordinal INTEGER,
                    type TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                """
            )
            con.execute(
                "INSERT INTO projection_projects VALUES (?, ?, ?)",
                (proj_id, "t3-demo", r"D:\Workspace\t3-demo"),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?, ?, ?)",
                (
                    t3_main_tid,
                    proj_id,
                    "重构 T3 监控面板",
                    "antigravity",
                    json.dumps(
                        {
                            "lineage": {
                                "parentThreadId": None,
                                "relationshipToParent": None,
                                "rootThreadId": t3_main_tid,
                            }
                        }
                    ),
                ),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?, ?, ?)",
                (
                    t3_sub_tid,
                    proj_id,
                    "OpenCode 子任务",
                    "opencode",
                    json.dumps(
                        {
                            "createdBy": "agent",
                            "modelSelection": {"model": "opencode/deepseek-v4.1-flash-free"},
                            "lineage": {
                                "parentThreadId": t3_main_tid,
                                "relationshipToParent": "subagent",
                                "rootThreadId": t3_main_tid,
                            },
                        }
                    ),
                ),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?, ?, ?)",
                (
                    t3_oc_tid,
                    proj_id,
                    "独立 OpenCode 会话",
                    "opencode",
                    json.dumps(
                        {
                            "modelSelection": {"model": "opencode/deepseek-v4.1-flash-free"},
                            "lineage": {
                                "parentThreadId": None,
                                "relationshipToParent": None,
                                "rootThreadId": t3_oc_tid,
                            },
                        }
                    ),
                ),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_subagents VALUES (?, ?, ?, ?, ?, ?)",
                ("sub-node-1", t3_main_tid, "opencode", "opencode", t3_sub_tid, "{}"),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?, ?, ?, ?, ?)",
                (
                    "pthd-agy",
                    t3_main_tid,
                    "antigravity",
                    "2026-11-24T09:00:00Z",
                    json.dumps({"nativeThreadRef": {"driver": "antigravity", "nativeId": native_sid}}),
                ),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?, ?, ?, ?, ?)",
                ("pthd-sub", t3_sub_tid, "opencode", "2026-11-24T09:01:00Z", "{}"),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?, ?, ?, ?, ?)",
                ("pthd-oc", t3_oc_tid, "opencode", "2026-11-24T09:02:00Z", "{}"),
            )
            # Antigravity 的轮次在 statev2 中也有汇总, 应自动跳过避免与 gen_metadata 重复计数
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "pturn-agy-1",
                    t3_main_tid,
                    "pthd-agy",
                    1,
                    "2026-11-24T09:00:01Z",
                    "2026-11-24T09:00:05Z",
                    json.dumps(
                        {
                            "turnTokenUsage": {
                                "inputTokens": 7500,
                                "cachedInputTokens": 6000,
                                "outputTokens": 400,
                                "reasoningTokens": 150,
                            }
                        }
                    ),
                ),
            )
            # OpenCode 子代理轮次: inputTokens=10000 含 cachedInputTokens=8000 => 新增 inp=2000
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "pturn-sub-1",
                    t3_sub_tid,
                    "pthd-sub",
                    1,
                    "2026-11-24T09:01:00Z",
                    "2026-11-24T09:01:05Z",
                    json.dumps(
                        {
                            "turnTokenUsage": {
                                "models": ["opencode/deepseek-v4.1-flash-free"],
                                "inputTokens": 10000,
                                "cachedInputTokens": 8000,
                                "outputTokens": 300,
                                "reasoningTokens": 100,
                            }
                        }
                    ),
                ),
            )
            # 独立 OpenCode 主会话轮次 (含多步调用后的上下文快照 tokenUsage)
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "pturn-oc-1",
                    t3_oc_tid,
                    "pthd-oc",
                    1,
                    "2026-11-24T09:50:00Z",
                    "2026-11-24T09:50:10Z",
                    json.dumps(
                        {
                            "tokenUsage": {
                                "usedTokens": 12500,
                                "maxTokens": 200000,
                                "inputTokens": 12000,
                                "cachedInputTokens": 10000,
                                "outputTokens": 500,
                                "reasoningOutputTokens": 200,
                            },
                            "turnTokenUsage": {
                                "models": ["opencode/deepseek-v4.1-flash-free"],
                                "inputTokens": 25000,
                                "cachedInputTokens": 20000,
                                "outputTokens": 600,
                                "reasoningTokens": 200,
                            },
                        }
                    ),
                ),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_turn_items VALUES (?, ?, ?, ?, ?)",
                ("item-1", "pturn-oc-1", 1, "dynamic_tool", json.dumps({"toolName": "execute"})),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_turn_items VALUES (?, ?, ?, ?, ?)",
                ("item-2", "pturn-oc-1", 2, "assistant_message", "{}"),
            )
            con.commit()
            con.close()

            p_sep = api.build_payload([t3_userdata], "all", subagent_mode="separate", source_key="t3")
            self.assertEqual(p_sep["overview"]["calls"], 3)
            self.assertEqual(p_sep["overview"]["sessions"], 3)
            self.assertEqual(p_sep["overview"]["input_tokens"], 1500 + 2000 + 5000)
            self.assertEqual(p_sep["overview"]["cache_read_tokens"], 6000 + 8000 + 20000)
            self.assertEqual(p_sep["overview"]["output_tokens"], 400 + 300 + 600)
            self.assertEqual(p_sep["overview"]["thinking_tokens"], 150 + 100 + 200)
            self.assertEqual(p_sep["overview"]["subagent_calls"], 1)
            self.assertEqual(p_sep["projects"][0]["name"], "t3-demo")
            self.assertEqual(p_sep["projects"][0]["calls"], 3)
            self.assertEqual({t["tool"]: t["calls"] for t in p_sep["tools"]}, {"execute": 1})
            titles = {s["session_id"]: s["title"] for s in p_sep["available_sessions"]}
            self.assertEqual(titles[native_sid], "重构 T3 监控面板")

            # merge 模式下跨 provider 的 OpenCode 子代理应并入父 Antigravity 会话
            p_merge = api.build_payload([t3_userdata], "all", subagent_mode="merge", source_key="t3")
            self.assertEqual(p_merge["overview"]["sessions"], 2)
            sess_calls = {s["session_id"]: s["calls"] for s in p_merge["available_sessions"]}
            self.assertEqual(sess_calls[native_sid], 2)


if __name__ == "__main__":
    unittest.main()
