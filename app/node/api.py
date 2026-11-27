#!/usr/bin/env python3
"""agy-monitor 数据采集与聚合后端。

零第三方依赖 (仅 Python 3.8+ 标准库):
- 只读快照读取 conversations/*.db 与 conversations/subagents/**/*.db (SQLite backup API + WAL 回退)
- 纯 Python 解析 gen_metadata 表的 Protobuf 二进制遥测数据
- 关联 conversations/*.meta (工作区路径) 与 brain/<id>/.system_generated/logs/transcript*.jsonl (会话标题与工具调用)
- 将聚合结果以单行 JSON 输出到 stdout
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import unquote, urlparse

# 显式空选哨兵: 与 server.mjs / index.html 保持一致
NONE = "__none__"

RANGE_MS = {
    "1h": 3_600_000,
    "12h": 12 * 3_600_000,
    "24h": 86_400_000,
    "7d": 7 * 86_400_000,
    "30d": 30 * 86_400_000,
    "all": None,
}
CUSTOM_RANGE_RE = re.compile(r"(\d+)h")
MAX_CUSTOM_HOURS = 8760  # 一年上限

DEFAULT_SOURCE = "ide"

SOURCE_DIRS = {
    "ide": ("antigravity",),
    "t3": (),
    "acp": ("antigravity-acp",),
    "cli": ("antigravity-cli",),
    "all": ("antigravity", "antigravity-acp", "antigravity-cli"),
}

T3_USER_REQ_RE = re.compile(r"<user_request>\s*(.*?)\s*</user_request>", re.DOTALL)
USER_REQ_RE = re.compile(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", re.DOTALL)
T3_META_BLOCKS_RE = re.compile(
    r"<(?:t3_code_instructions|runtime_info|ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>.*?"
    r"</(?:t3_code_instructions|runtime_info|ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>",
    re.DOTALL,
)
TAG_STRIP_RE = re.compile(r"<[^>]+>")


# ---------------------------------------------------------------------------
# 数据目录定位
# ---------------------------------------------------------------------------

def default_data_dir() -> Path:
    env = os.environ.get("AGY_DATA_DIR", "").strip()
    if env:
        return Path(env).expanduser()
    return Path.home() / ".gemini" / "antigravity"


def default_t3_userdata_dir() -> Path:
    env = os.environ.get("T3_USERDATA_DIR", "").strip()
    if env:
        return Path(env).expanduser()
    return Path.home() / ".t3" / "userdata"


def resolve_data_dirs(data_dirs_arg: Sequence[str], source_key: str = DEFAULT_SOURCE) -> List[Path]:
    """根据 --data-dir 与 --source 解析要扫描的数据根目录列表。"""
    if data_dirs_arg:
        dirs: List[Path] = []
        for item in data_dirs_arg:
            for part in item.split(","):
                p = part.strip()
                if p:
                    dirs.append(Path(p).expanduser())
        if dirs:
            return dirs

    env = os.environ.get("AGY_DATA_DIR", "").strip()
    if env and source_key == DEFAULT_SOURCE:
        return [Path(env).expanduser()]

    names = SOURCE_DIRS.get(source_key, SOURCE_DIRS[DEFAULT_SOURCE])
    gemini_root = Path.home() / ".gemini"
    out = [gemini_root / name for name in names]
    if source_key in ("t3", "all"):
        out.append(default_t3_userdata_dir())
    return out


# ---------------------------------------------------------------------------
# 零依赖 Protobuf 解析器
# ---------------------------------------------------------------------------

def read_varint(buf: bytes, pos: int) -> Tuple[int, int]:
    val = 0
    shift = 0
    n = len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7
        if shift > 70:
            raise ValueError("varint overflow")
    raise ValueError("truncated varint")


def parse_pb(buf: bytes) -> Dict[int, List[Any]]:
    """将 Protobuf 二进制解析为 {field_number: [values...]}。"""
    pos = 0
    n = len(buf)
    out: Dict[int, List[Any]] = {}
    while pos < n:
        tag, pos = read_varint(buf, pos)
        fn = tag >> 3
        wt = tag & 7
        if fn == 0:
            break
        if wt == 0:  # varint
            val, pos = read_varint(buf, pos)
        elif wt == 1:  # 64-bit
            if pos + 8 > n:
                break
            val = int.from_bytes(buf[pos : pos + 8], "little")
            pos += 8
        elif wt == 2:  # length-delimited
            ln, pos = read_varint(buf, pos)
            if ln < 0 or pos + ln > n:
                break
            val = buf[pos : pos + ln]
            pos += ln
        elif wt == 5:  # 32-bit
            if pos + 4 > n:
                break
            val = int.from_bytes(buf[pos : pos + 4], "little")
            pos += 4
        else:
            break
        out.setdefault(fn, []).append(val)
    return out


def _pb_sub(msg: Dict[int, List[Any]], field_no: int) -> Dict[int, List[Any]]:
    vals = msg.get(field_no)
    if not vals:
        return {}
    raw = vals[0]
    if isinstance(raw, (bytes, bytearray)):
        try:
            return parse_pb(bytes(raw))
        except ValueError:
            return {}
    return {}


def _pb_int(msg: Dict[int, List[Any]], field_no: int, default: int = 0) -> int:
    vals = msg.get(field_no)
    if not vals:
        return default
    v = vals[0]
    return int(v) if isinstance(v, int) else default


def _pb_str(msg: Dict[int, List[Any]], field_no: int, default: str = "") -> str:
    vals = msg.get(field_no)
    if not vals:
        return default
    v = vals[0]
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).decode("utf-8", "replace")
    return default


def _pb_duration_ms(msg: Dict[int, List[Any]], field_no: int) -> int:
    sub = _pb_sub(msg, field_no)
    if not sub:
        return 0
    sec = _pb_int(sub, 1, 0)
    nanos = _pb_int(sub, 2, 0)
    return max(0, sec * 1000 + nanos // 1_000_000)


def _pb_timestamp_ms(msg: Dict[int, List[Any]], field_no: int) -> int:
    sub = _pb_sub(msg, field_no)
    if not sub:
        return 0
    sec = _pb_int(sub, 1, 0)
    nanos = _pb_int(sub, 2, 0)
    if sec <= 0:
        return 0
    return sec * 1000 + nanos // 1_000_000


def decode_gen_metadata(blob: bytes) -> Optional[dict]:
    """解析 gen_metadata.data 单条记录。

    失败调用 (例如网络报错) 在顶层没有 Field 1, 返回 None 跳过。
    """
    if not blob:
        return None
    try:
        top = parse_pb(blob)
    except ValueError:
        return None

    f1 = _pb_sub(top, 1)
    if not f1:
        return None

    f4 = _pb_sub(f1, 4)
    inp = _pb_int(f4, 2, 0)
    outp = _pb_int(f4, 3, 0)
    cr = _pb_int(f4, 5, 0)
    content_tok = _pb_int(f4, 9, 0)
    thinking_tok = _pb_int(f4, 10, 0)

    # 兼容未拆分的场景
    if content_tok == 0 and thinking_tok == 0 and outp > 0:
        content_tok = outp
    elif outp == 0 and (content_tok > 0 or thinking_tok > 0):
        outp = content_tok + thinking_tok

    f9 = _pb_sub(f1, 9)
    ts_ms = _pb_timestamp_ms(f9, 4)
    f9_10 = _pb_sub(f9, 10)
    context_limit = _pb_int(f9_10, 4, 0)

    dur_ms = _pb_duration_ms(f1, 11)
    ttft_ms = _pb_duration_ms(f1, 12)

    model = _pb_str(f1, 21).strip() or _pb_str(f1, 19).strip() or "unknown"

    kvs: Dict[str, str] = {}
    for kv_raw in f1.get(20, []):
        if isinstance(kv_raw, (bytes, bytearray)):
            try:
                kv = parse_pb(bytes(kv_raw))
                k = _pb_str(kv, 1)
                if k:
                    kvs[k] = _pb_str(kv, 2)
            except ValueError:
                continue

    if inp == 0 and outp == 0 and cr == 0:
        return None

    return {
        "ts": ts_ms,
        "model": model,
        "inp": inp,
        "outp": outp,
        "content": content_tok,
        "thinking": thinking_tok,
        "cr": cr,
        "dur_ms": dur_ms,
        "ttft_ms": ttft_ms,
        "context_limit": context_limit,
        "kvs": kvs,
    }


# ---------------------------------------------------------------------------
# SQLite 只读快照
# ---------------------------------------------------------------------------

def open_snapshot(db_path: Path) -> Tuple[sqlite3.Connection, Optional[Callable[[], None]]]:
    """只读快照: 优先使用 SQLite backup API 拷贝至内存库, 极端锁场景回退复制三件套。"""
    src = None
    try:
        uri = f"file:{db_path.as_posix()}?mode=ro"
        src = sqlite3.connect(uri, uri=True, timeout=3)
        dst = sqlite3.connect(":memory:")
        with dst:
            src.backup(dst)
        src.close()
        return dst, None
    except sqlite3.Error:
        if src is not None:
            try:
                src.close()
            except sqlite3.Error:
                pass

    tmpdir = Path(tempfile.mkdtemp(prefix="agy-monitor-"))
    try:
        base = tmpdir / "snap.db"
        shutil.copy2(db_path, base)
        for suffix in ("-wal", "-shm"):
            side = Path(str(db_path) + suffix)
            if side.exists():
                shutil.copy2(side, Path(str(base) + suffix))
        con = sqlite3.connect(str(base))
        return con, lambda: shutil.rmtree(tmpdir, ignore_errors=True)
    except Exception:
        shutil.rmtree(tmpdir, ignore_errors=True)
        raise


def read_gen_metadata_rows(db_path: Path) -> List[Tuple[int, bytes]]:
    con, cleanup = open_snapshot(db_path)
    try:
        has_table = con.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='gen_metadata'"
        ).fetchone()
        if not has_table:
            return []
        return con.execute("SELECT idx, data FROM gen_metadata ORDER BY idx").fetchall()
    finally:
        con.close()
        if cleanup:
            cleanup()


# ---------------------------------------------------------------------------
# 元数据与轨迹解析 (.meta & brain/*/transcript*.jsonl)
# ---------------------------------------------------------------------------

def _uri_to_local_path(uri: str) -> str:
    if not uri:
        return ""
    u = uri.strip()
    if u.startswith("file://"):
        parsed = urlparse(u)
        path = unquote(parsed.path or "")
        # Windows file:///C:/... -> C:\...
        if len(path) >= 3 and path[0] == "/" and path[2] == ":":
            path = path[1:]
        if parsed.netloc and parsed.netloc != "localhost":
            path = f"\\\\{parsed.netloc}{path}"
        return path.replace("/", "\\") if os.name == "nt" else path
    return u


def read_conversation_summaries(data_root: Path) -> Dict[str, Tuple[str, str]]:
    """读取 conversation_summaries.db 中的 AI 标题与工作区 (antigravity-cli / ide)。"""
    db_path = data_root / "conversation_summaries.db"
    if not db_path.is_file():
        return {}
    out: Dict[str, Tuple[str, str]] = {}
    con = None
    cleanup = None
    try:
        con, cleanup = open_snapshot(db_path)
        has_table = con.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='conversation_summaries'"
        ).fetchone()
        if not has_table:
            return out
        rows = con.execute(
            "SELECT conversation_id, title, workspace_uris FROM conversation_summaries"
        ).fetchall()
        for cid, title, ws_uris in rows:
            if not cid:
                continue
            ws = ""
            if ws_uris:
                try:
                    arr = json.loads(ws_uris)
                    if isinstance(arr, list) and arr:
                        ws = _uri_to_local_path(str(arr[0]))
                except Exception:
                    pass
            out[str(cid)] = (str(title or "").strip(), ws)
    except Exception:
        return {}
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        if cleanup:
            cleanup()
    return out


def read_session_meta(meta_path: Path) -> str:
    if not meta_path.is_file():
        return ""
    try:
        obj = json.loads(meta_path.read_text("utf-8"))
        if isinstance(obj, dict):
            cwd = obj.get("cwd") or obj.get("allowed_tools_workspace") or ""
            return str(cwd).strip()
    except Exception:
        pass
    return ""


def clean_user_title(raw: str) -> str:
    """从 USER_INPUT.content 中提取干净的标题文本 (兼容 T3 Code <user_request> 包裹)。"""
    if not raw:
        return ""
    m_t3 = T3_USER_REQ_RE.search(raw)
    if m_t3:
        text = m_t3.group(1)
    else:
        m = USER_REQ_RE.search(raw)
        text = m.group(1) if m else raw
    text = T3_META_BLOCKS_RE.sub(" ", text)
    # 去掉 Embedded resource 头部提示, 尽量保留有意义的文字
    text = TAG_STRIP_RE.sub(" ", text)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines:
        return ""
    # 如果第一行是 "Embedded resource (...):" 且后面还有正文, 优先取后面一行
    if len(lines) > 1 and lines[0].startswith("Embedded resource ("):
        for ln in lines[1:]:
            if not ln.startswith("#"):
                return ln[:80]
    return lines[0][:80]


def parse_iso_ts_ms(iso_str: str) -> int:
    if not iso_str:
        return 0
    s = iso_str.strip()
    # 兼容 "2026-11-14T05:25:03Z" 与带毫秒/偏移格式
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        from datetime import datetime
        dt = datetime.fromisoformat(s)
        return int(dt.timestamp() * 1000)
    except Exception:
        return 0


def read_transcript_info(data_root: Path, session_id: str) -> Tuple[str, Dict[int, dict]]:
    """读取会话的标题与 step_index -> {tools, ts_ms} 映射。"""
    logs_dir = data_root / "brain" / session_id / ".system_generated" / "logs"
    full_path = logs_dir / "transcript_full.jsonl"
    compact_path = logs_dir / "transcript.jsonl"
    target = full_path if full_path.is_file() else compact_path

    title = ""
    steps: Dict[int, dict] = {}
    if not target.is_file():
        return title, steps

    try:
        with target.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                t = obj.get("type")
                if not title and t == "USER_INPUT":
                    title = clean_user_title(str(obj.get("content") or ""))
                elif t == "PLANNER_RESPONSE":
                    si = obj.get("step_index")
                    if isinstance(si, int):
                        tools: List[str] = []
                        for tc in obj.get("tool_calls") or []:
                            if isinstance(tc, dict) and tc.get("name"):
                                tools.append(str(tc["name"]))
                        steps[si] = {
                            "tools": tools,
                            "ts_ms": parse_iso_ts_ms(str(obj.get("created_at") or "")),
                        }
    except OSError:
        pass

    return title, steps


# ---------------------------------------------------------------------------
# 数据收集与标准化记录
# ---------------------------------------------------------------------------

NON_TOOL_TURN_ITEMS = {
    "user_message",
    "assistant_message",
    "reasoning",
    "checkpoint",
    "approval_request",
    "plan",
    "todo_list",
}


def _expand_data_roots(data_roots: Sequence[Path]) -> Tuple[List[Path], List[Path], List[Path]]:
    """展开数据根目录:

    返回 (agy_roots, t3_userdata_roots, t3_meta_only_roots):
    - 若传入 ~/.t3 或 ~/.t3/userdata, 自动发现其下 providers/antigravity/*/antigravity-acp
      并记录该 userdata 目录以读取 statev2.sqlite (含其他 provider 的会话用量)
    - 若直接传入 providers/antigravity/<hash>/antigravity-acp, 仅关联上层 statev2.sqlite 补全标题与工作区
    """
    agy_roots: List[Path] = []
    t3_roots: List[Path] = []
    t3_meta_only: List[Path] = []
    seen_agy = set()
    seen_t3 = set()

    def add_agy(p: Path) -> None:
        key = str(p)
        if key not in seen_agy:
            seen_agy.add(key)
            agy_roots.append(p)

    def add_t3(u: Path) -> None:
        key = str(u)
        if key not in seen_t3:
            seen_t3.add(key)
            t3_roots.append(u)
        prov_agy = u / "providers" / "antigravity"
        if prov_agy.is_dir():
            try:
                children = sorted(prov_agy.iterdir())
            except OSError:
                children = []
            for inst in children:
                if not inst.is_dir():
                    continue
                acp_sub = inst / "antigravity-acp"
                if acp_sub.is_dir():
                    add_agy(acp_sub)
                elif (inst / "conversations").is_dir():
                    add_agy(inst)

    for root in data_roots:
        sub_userdata = root / "userdata"
        if (sub_userdata / "statev2.sqlite").is_file() or (sub_userdata / "providers").is_dir():
            add_t3(sub_userdata)
            continue
        if (
            (root / "statev2.sqlite").is_file()
            or (root / "providers").is_dir()
            or (root.name.lower() == "userdata" and root.parent.name.lower() == ".t3")
        ):
            add_t3(root)
            continue

        add_agy(root)
        # 直接指向 providers/antigravity/<hash>/antigravity-acp 时, 尝试向上查找 statev2.sqlite 仅做元数据增强
        for anc in list(root.parents)[:4]:
            if (anc / "statev2.sqlite").is_file() and (anc / "providers").is_dir():
                if str(anc) not in seen_t3 and anc not in t3_meta_only:
                    t3_meta_only.append(anc)
                break

    return agy_roots, t3_roots, t3_meta_only


def read_t3_state(t3_userdata: Path, include_turns: bool = True) -> dict:
    """只读解析 T3 Code 的 statev2.sqlite:

    1) 提取项目工作区、线程标题与子代理血缘, 映射到 Antigravity native session_id
    2) 当 include_turns=True 时, 额外提取非 Antigravity provider (如 opencode/codex/claude) 的轮次 Token 与工具统计
    """
    empty = {"has_db": False, "native_meta": {}, "thread_meta": {}, "turns": []}
    db_path = t3_userdata / "statev2.sqlite"
    if not db_path.is_file():
        return empty

    con = None
    cleanup = None
    try:
        con, cleanup = open_snapshot(db_path)
        tables = {
            str(r[0])
            for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }

        projects: Dict[str, str] = {}
        if "projection_projects" in tables:
            for pid, ws_root in con.execute(
                "SELECT project_id, workspace_root FROM projection_projects"
            ).fetchall():
                if pid:
                    projects[str(pid)] = str(ws_root or "").strip()

        threads: Dict[str, dict] = {}
        if "projection_threads" in tables:
            for tid, pid, title, wt_path in con.execute(
                "SELECT thread_id, project_id, title, worktree_path FROM projection_threads"
            ).fetchall():
                if not tid:
                    continue
                ws = projects.get(str(pid or ""), "") or str(wt_path or "").strip()
                threads[str(tid)] = {
                    "title": str(title or "").strip(),
                    "ws": ws,
                    "is_subagent": False,
                    "parent_tid": "",
                    "root_tid": "",
                    "subagent_type": "",
                    "default_model": "",
                }

        if "orchestration_v2_projection_threads" in tables:
            for tid, pid, title, def_prov, pjson in con.execute(
                "SELECT thread_id, project_id, title, default_provider, payload_json "
                "FROM orchestration_v2_projection_threads"
            ).fetchall():
                if not tid:
                    continue
                tid_s = str(tid)
                pobj: dict = {}
                if pjson:
                    try:
                        parsed = json.loads(pjson)
                        if isinstance(parsed, dict):
                            pobj = parsed
                    except ValueError:
                        pass
                ws = projects.get(str(pid or ""), "") or str(pobj.get("worktreePath") or "").strip()
                lineage = pobj.get("lineage") if isinstance(pobj.get("lineage"), dict) else {}
                parent_tid = str(lineage.get("parentThreadId") or "").strip()
                root_tid = str(lineage.get("rootThreadId") or "").strip()
                rel = str(lineage.get("relationshipToParent") or "").strip()
                is_sub = (rel == "subagent") or (
                    bool(parent_tid) and parent_tid != tid_s and pobj.get("createdBy") == "agent"
                )
                if not is_sub:
                    parent_tid = ""
                    root_tid = ""
                elif not root_tid or root_tid == tid_s:
                    root_tid = parent_tid

                msel = pobj.get("modelSelection") if isinstance(pobj.get("modelSelection"), dict) else {}
                def_model = str(msel.get("model") or "").strip()
                threads[tid_s] = {
                    "title": str(title or "").strip(),
                    "ws": ws,
                    "is_subagent": is_sub,
                    "parent_tid": parent_tid,
                    "root_tid": root_tid,
                    "subagent_type": str(def_prov or "subagent") if is_sub else "",
                    "default_model": def_model,
                }

        if "orchestration_v2_projection_subagents" in tables:
            for child_tid, parent_tid, prov, driver, pjson in con.execute(
                "SELECT child_thread_id, thread_id, provider, driver, payload_json "
                "FROM orchestration_v2_projection_subagents"
            ).fetchall():
                if not child_tid:
                    continue
                ctid = str(child_tid)
                ptid = str(parent_tid or "").strip()
                sub_type = str(driver or prov or "subagent").strip()
                th = threads.get(ctid)
                if th is None:
                    pobj = {}
                    if pjson:
                        try:
                            parsed = json.loads(pjson)
                            if isinstance(parsed, dict):
                                pobj = parsed
                        except ValueError:
                            pass
                    parent_ws = threads.get(ptid, {}).get("ws", "")
                    th = threads[ctid] = {
                        "title": str(pobj.get("title") or "").strip(),
                        "ws": parent_ws,
                        "is_subagent": True,
                        "parent_tid": ptid,
                        "root_tid": threads.get(ptid, {}).get("root_tid") or ptid,
                        "subagent_type": sub_type,
                        "default_model": str(pobj.get("model") or "").strip(),
                    }
                else:
                    th["is_subagent"] = True
                    if ptid and not th["parent_tid"]:
                        th["parent_tid"] = ptid
                    if not th["root_tid"]:
                        th["root_tid"] = threads.get(th["parent_tid"], {}).get("root_tid") or th["parent_tid"]
                    if sub_type:
                        th["subagent_type"] = sub_type

        provider_threads: Dict[str, dict] = {}
        native_to_tid: Dict[str, str] = {}
        tid_to_native: Dict[str, str] = {}
        if "orchestration_v2_projection_provider_threads" in tables:
            for ptid, tid, prov, _upd, pjson in con.execute(
                "SELECT provider_thread_id, thread_id, provider, updated_at, payload_json "
                "FROM orchestration_v2_projection_provider_threads ORDER BY updated_at ASC"
            ).fetchall():
                if not ptid:
                    continue
                pobj = {}
                if pjson:
                    try:
                        parsed = json.loads(pjson)
                        if isinstance(parsed, dict):
                            pobj = parsed
                    except ValueError:
                        pass
                nref = pobj.get("nativeThreadRef") if isinstance(pobj.get("nativeThreadRef"), dict) else {}
                native_id = str(nref.get("nativeId") or "").strip()
                driver = str(nref.get("driver") or prov or "").strip()
                nmeta = pobj.get("nativeMetadata") if isinstance(pobj.get("nativeMetadata"), dict) else {}
                msel = nmeta.get("modelSelection") if isinstance(nmeta.get("modelSelection"), dict) else {}
                pt_model = str(msel.get("model") or "").strip()
                tid_s = str(tid or "").strip()
                provider_threads[str(ptid)] = {
                    "thread_id": tid_s,
                    "provider": str(prov or "").strip(),
                    "driver": driver,
                    "native_id": native_id,
                    "model": pt_model,
                }
                if driver == "antigravity" and native_id and tid_s:
                    native_to_tid[native_id] = tid_s
                    tid_to_native[tid_s] = native_id

        def map_tid(tid_val: str) -> str:
            return tid_to_native.get(tid_val, tid_val) if tid_val else ""

        thread_meta: Dict[str, dict] = {}
        for tid_s, th in threads.items():
            sid = map_tid(tid_s)
            thread_meta[sid] = {
                "session_id": sid,
                "title": th["title"],
                "ws": th["ws"],
                "is_subagent": th["is_subagent"],
                "parent_session_id": map_tid(th["parent_tid"]),
                "root_session_id": map_tid(th["root_tid"]) or map_tid(th["parent_tid"]),
                "subagent_type": th["subagent_type"],
            }

        native_meta: Dict[str, dict] = {}
        for native_id, tid_s in native_to_tid.items():
            sid = map_tid(tid_s)
            if sid in thread_meta:
                native_meta[native_id] = dict(thread_meta[sid], session_id=native_id)

        turns: List[dict] = []
        if include_turns and "orchestration_v2_projection_provider_turns" in tables:
            turn_tools: Dict[str, List[str]] = {}
            if "orchestration_v2_projection_turn_items" in tables:
                for pturn_id, itype, ipjson in con.execute(
                    "SELECT provider_turn_id, type, payload_json "
                    "FROM orchestration_v2_projection_turn_items "
                    "WHERE provider_turn_id IS NOT NULL ORDER BY ordinal ASC"
                ).fetchall():
                    tname = str(itype or "").strip()
                    if not tname or tname in NON_TOOL_TURN_ITEMS:
                        continue
                    if ipjson:
                        try:
                            ipobj = json.loads(ipjson)
                            if isinstance(ipobj, dict):
                                custom = ipobj.get("toolName") or ipobj.get("tool") or ipobj.get("name")
                                if isinstance(custom, str) and custom.strip():
                                    tname = custom.strip()
                        except ValueError:
                            pass
                    turn_tools.setdefault(str(pturn_id), []).append(tname)

            try:
                db_mtime_ms = int(db_path.stat().st_mtime * 1000)
            except OSError:
                db_mtime_ms = 0

            for idx_n, (pturn_id, tid, pthd_id, ordinal, started_at, completed_at, tpjson) in enumerate(
                con.execute(
                    "SELECT provider_turn_id, thread_id, provider_thread_id, ordinal, "
                    "started_at, completed_at, payload_json "
                    "FROM orchestration_v2_projection_provider_turns "
                    "ORDER BY started_at ASC, ordinal ASC"
                ).fetchall()
            ):
                if not pturn_id or not tpjson:
                    continue
                try:
                    tpobj = json.loads(tpjson)
                except ValueError:
                    continue
                if not isinstance(tpobj, dict):
                    continue

                pt_info = provider_threads.get(str(pthd_id or ""), {})
                prov = pt_info.get("provider") or ""
                native_id = pt_info.get("native_id") or ""
                tid_s = str(tid or pt_info.get("thread_id") or "").strip()
                th_info = threads.get(tid_s, {})

                ttu = tpobj.get("turnTokenUsage") if isinstance(tpobj.get("turnTokenUsage"), dict) else {}
                tu = tpobj.get("tokenUsage") if isinstance(tpobj.get("tokenUsage"), dict) else {}

                total_inp = int(ttu.get("inputTokens") or 0)
                cr = int(ttu.get("cachedInputTokens") or 0)
                outp = int(ttu.get("outputTokens") or 0)
                reason = int(ttu.get("reasoningTokens") or 0)
                if total_inp == 0 and cr == 0 and outp == 0 and tu:
                    total_inp = int(tu.get("inputTokens") or 0)
                    cr = int(tu.get("cachedInputTokens") or 0)
                    outp = int(tu.get("outputTokens") or 0)
                    reason = int(tu.get("reasoningOutputTokens") or 0)

                inp = max(0, total_inp - cr)
                thinking = min(outp, max(0, reason))
                content = max(0, outp - thinking)
                if inp == 0 and outp == 0 and cr == 0:
                    continue

                ctx_limit = int(tu.get("maxTokens") or 0) if tu else 0
                ctx_used = int(tu.get("inputTokens") or tu.get("usedTokens") or (inp + cr)) if tu else (inp + cr)

                ttu_models = ttu.get("models") if isinstance(ttu.get("models"), list) else []
                first_model = next((str(m).strip() for m in ttu_models if isinstance(m, str) and m.strip()), "")
                model = (
                    first_model
                    or pt_info.get("model")
                    or th_info.get("default_model")
                    or prov
                    or "unknown"
                )

                start_ms = parse_iso_ts_ms(str(started_at or ""))
                end_ms = parse_iso_ts_ms(str(completed_at or ""))
                ts_ms = start_ms or end_ms or db_mtime_ms
                dur_ms = max(0, end_ms - start_ms) if (start_ms > 0 and end_ms >= start_ms) else 0

                sid = map_tid(tid_s) or str(pturn_id)
                tmeta = thread_meta.get(sid, {})
                turns.append(
                    {
                        "provider": prov,
                        "native_id": native_id,
                        "ts": ts_ms,
                        "idx": int(ordinal) if isinstance(ordinal, int) else idx_n,
                        "model": model,
                        "session_id": sid,
                        "root_session_id": tmeta.get("root_session_id", ""),
                        "parent_session_id": tmeta.get("parent_session_id", ""),
                        "is_subagent": bool(tmeta.get("is_subagent", False)),
                        "subagent_type": tmeta.get("subagent_type", ""),
                        "request_id": str(pturn_id),
                        "inp": inp,
                        "outp": outp,
                        "content": content,
                        "thinking": thinking,
                        "cr": cr,
                        "dur_ms": dur_ms,
                        "ttft_ms": 0,
                        "context_limit": ctx_limit,
                        "context_used": ctx_used,
                        "tools": turn_tools.get(str(pturn_id), []),
                    }
                )

        return {
            "has_db": True,
            "native_meta": native_meta,
            "thread_meta": thread_meta,
            "turns": turns,
        }
    except (sqlite3.Error, OSError):
        return empty
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        if cleanup:
            cleanup()


def discover_db_files(data_roots: Sequence[Path]) -> List[Tuple[Path, Path, Optional[str]]]:
    """扫描所有 data_root 下的会话 db 文件。

    返回列表: [(data_root, db_path, path_parent_session_id), ...]
    """
    items: List[Tuple[Path, Path, Optional[str]]] = []
    seen_paths = set()
    for root in data_roots:
        convs = root / "conversations"
        if not convs.is_dir():
            continue
        # 顶层 conversations/<session_id>.db
        for db in sorted(convs.glob("*.db")):
            rp = str(db.resolve())
            if rp not in seen_paths:
                seen_paths.add(rp)
                items.append((root, db, None))
        # 子智能体 conversations/subagents/<parent_id>/<sub_id>.db
        sub_root = convs / "subagents"
        if sub_root.is_dir():
            for db in sorted(sub_root.rglob("*.db")):
                rp = str(db.resolve())
                if rp not in seen_paths:
                    seen_paths.add(rp)
                    rel = db.relative_to(sub_root)
                    parent_hint = rel.parts[0] if len(rel.parts) >= 2 else None
                    items.append((root, db, parent_hint))
    return items


def normalize_thinking_split(records: List[dict]) -> None:
    """修正部分模型 (如 claude) 不上报正文/思考拆分的情况。

    这类模型的 Field 4.10 恒等于 Field 4.3 (总输出) 且没有 Field 4.9,
    直接当作思考 Token 会得到 "思考占比 100%" 的误导结果。
    若某模型的所有记录都满足该特征, 则视为"未拆分": 全部计入正文, 思考记 0。
    """
    has_real_split: Dict[str, bool] = {}
    for r in records:
        m = r["model"]
        if r["content"] > 0 or (r["thinking"] > 0 and r["thinking"] != r["outp"]):
            has_real_split[m] = True
        else:
            has_real_split.setdefault(m, False)
    for r in records:
        if not has_real_split.get(r["model"]) and r["thinking"] == r["outp"] and r["content"] == 0:
            r["content"] = r["outp"]
            r["thinking"] = 0


def fetch_all(
    data_roots: Sequence[Path],
    subagent_mode: str = "separate",
) -> Tuple[List[dict], int]:
    """采集、关联并去重所有会话调用记录。

    返回 (records, session_files_count)。
    """
    agy_roots, t3_userdata_roots, t3_meta_only_roots = _expand_data_roots(data_roots)
    db_items = discover_db_files(agy_roots)
    summaries_by_root: Dict[Path, Dict[str, Tuple[str, str]]] = {}
    for root in agy_roots:
        summaries_by_root[root] = read_conversation_summaries(root)

    t3_native_meta: Dict[str, dict] = {}
    t3_thread_meta: Dict[str, dict] = {}
    t3_turns: List[dict] = []
    t3_db_count = 0

    for u_root in t3_meta_only_roots:
        st = read_t3_state(u_root, include_turns=False)
        t3_native_meta.update(st["native_meta"])
        t3_thread_meta.update(st["thread_meta"])

    for u_root in t3_userdata_roots:
        st = read_t3_state(u_root, include_turns=True)
        if st["has_db"]:
            t3_db_count += 1
        t3_native_meta.update(st["native_meta"])
        t3_thread_meta.update(st["thread_meta"])
        t3_turns.extend(st["turns"])

    session_meta_map: Dict[str, dict] = {}
    for sid, meta in t3_thread_meta.items():
        session_meta_map[sid] = dict(meta)

    raw_records: List[dict] = []
    agy_db_session_ids = set()

    # 第一遍: 读取每个 Antigravity db 的元数据、transcript 和 gen_metadata
    for root, db_path, path_parent_id in db_items:
        session_id = db_path.stem
        ws = read_session_meta(db_path.with_suffix(".meta"))
        title, steps = read_transcript_info(root, session_id)
        sum_title, sum_ws = summaries_by_root.get(root, {}).get(session_id, ("", ""))
        if sum_title:
            title = sum_title
        if not ws and sum_ws:
            ws = sum_ws

        t3_m = t3_native_meta.get(session_id)
        if t3_m:
            if t3_m.get("title"):
                title = t3_m["title"]
            if t3_m.get("ws"):
                ws = t3_m["ws"]

        try:
            rows = read_gen_metadata_rows(db_path)
        except (sqlite3.Error, OSError):
            # 单个会话库损坏或被占用时跳过, 不影响整体看板
            continue
        agy_db_session_ids.add(session_id)
        t3_is_sub = bool(t3_m and t3_m.get("is_subagent"))
        t3_parent = (t3_m.get("parent_session_id") if t3_m else "") or ""
        t3_root = (t3_m.get("root_session_id") if t3_m else "") or ""
        t3_sub_type = (t3_m.get("subagent_type") if t3_m else "") or ""

        sess_info = session_meta_map.setdefault(
            session_id,
            {
                "session_id": session_id,
                "title": title,
                "ws": ws,
                "is_subagent": (path_parent_id is not None) or t3_is_sub,
                "parent_session_id": path_parent_id or t3_parent,
                "root_session_id": path_parent_id or t3_root or t3_parent,
                "subagent_type": t3_sub_type,
            },
        )
        if title:
            sess_info["title"] = title
        if ws:
            sess_info["ws"] = ws

        for idx, blob in rows:
            decoded = decode_gen_metadata(blob)
            if decoded is None:
                continue

            kvs = decoded["kvs"]
            parent_id = kvs.get("parent_cascade_id") or path_parent_id or t3_parent or ""
            root_id = kvs.get("root_cascade_id") or t3_root or parent_id or ""
            sub_type = kvs.get("subagent_type") or t3_sub_type or ""
            is_sub = bool(parent_id or sub_type or path_parent_id or t3_is_sub)

            if is_sub:
                sess_info["is_subagent"] = True
                if parent_id and not sess_info["parent_session_id"]:
                    sess_info["parent_session_id"] = parent_id
                if root_id and not sess_info["root_session_id"]:
                    sess_info["root_session_id"] = root_id
                if sub_type and not sess_info["subagent_type"]:
                    sess_info["subagent_type"] = sub_type

            # 关联 transcript 中的 PLANNER_RESPONSE (last_step_index + 1)
            tools: List[str] = []
            fallback_ts = 0
            ls_raw = kvs.get("last_step_index")
            if ls_raw is not None and ls_raw.lstrip("-").isdigit():
                step_info = steps.get(int(ls_raw) + 1)
                if step_info:
                    tools = step_info["tools"]
                    fallback_ts = step_info["ts_ms"]

            ts_ms = decoded["ts"] or fallback_ts
            if ts_ms <= 0:
                try:
                    ts_ms = int(db_path.stat().st_mtime * 1000)
                except OSError:
                    ts_ms = 0

            req_id = kvs.get("request_id") or f"{session_id}:{idx}"

            raw_records.append(
                {
                    "ts": ts_ms,
                    "idx": idx,
                    "model": decoded["model"],
                    "session_id": session_id,
                    "root_session_id": root_id,
                    "parent_session_id": parent_id,
                    "is_subagent": is_sub,
                    "subagent_type": sub_type,
                    "request_id": req_id,
                    "inp": decoded["inp"],
                    "outp": decoded["outp"],
                    "content": decoded["content"],
                    "thinking": decoded["thinking"],
                    "cr": decoded["cr"],
                    "dur_ms": decoded["dur_ms"],
                    "ttft_ms": decoded["ttft_ms"],
                    "context_limit": decoded["context_limit"],
                    "tools": tools,
                }
            )

    # 补充 T3 Code 中其他 provider (如 opencode/codex/claude) 的轮次记录;
    # Antigravity 会话优先使用上方更精细的 gen_metadata, 避免重复计数
    for turn in t3_turns:
        if turn["provider"] == "antigravity" and (
            not turn["native_id"] or turn["native_id"] in agy_db_session_ids
        ):
            continue
        rec_copy = dict(turn)
        rec_copy.pop("provider", None)
        rec_copy.pop("native_id", None)
        raw_records.append(rec_copy)

    # 第二遍: 补全 Subagent 工作区继承与标题生成, 并按 request_id 去重
    def resolve_ws(sid: str) -> str:
        visited = set()
        cur = sid
        while cur and cur not in visited:
            visited.add(cur)
            info = session_meta_map.get(cur)
            if not info:
                break
            if info["ws"]:
                return info["ws"]
            cur = info["parent_session_id"] or info["root_session_id"]
        return ""

    def resolve_title(sid: str) -> str:
        info = session_meta_map.get(sid)
        if not info:
            return sid[:8]
        if info["title"]:
            return info["title"]
        if info["is_subagent"]:
            tag = info["subagent_type"] or "subagent"
            parent_sid = info["parent_session_id"] or info["root_session_id"]
            p_info = session_meta_map.get(parent_sid) if parent_sid else None
            p_title = (p_info["title"] if p_info else "") or (parent_sid[:8] if parent_sid else "")
            if p_title:
                return f"[{tag}] {p_title}"
            return f"[{tag}] {sid[:8]}"
        return sid[:8]

    # 先按时间戳排序, 保证去重保留最早一条且顺序确定
    raw_records.sort(key=lambda r: (r["ts"], r["session_id"], r["idx"]))

    seen_req = set()
    out: List[dict] = []
    for rec in raw_records:
        if subagent_mode == "exclude" and rec["is_subagent"]:
            continue
        rid = rec["request_id"]
        if rid in seen_req:
            continue
        seen_req.add(rid)

        effective_sid = rec["session_id"]
        if subagent_mode == "merge" and rec["is_subagent"]:
            effective_sid = rec["root_session_id"] or rec["parent_session_id"] or rec["session_id"]

        rec["effective_session_id"] = effective_sid
        rec["session_title"] = resolve_title(effective_sid)
        rec["ws"] = resolve_ws(effective_sid) or resolve_ws(rec["session_id"])
        out.append(rec)

    normalize_thinking_split(out)
    return out, len(db_items) + t3_db_count


# ---------------------------------------------------------------------------
# 指标计算与时间分桶工具
# ---------------------------------------------------------------------------

def pct_hit_rate(cache_read: int, inp: int) -> float:
    """缓存命中率 (%), 保留两位小数; input > 0 时封顶 99.99。"""
    tot = cache_read + inp
    if not tot:
        return 0.0
    v = cache_read / tot * 100
    if inp > 0 and v >= 99.99:
        v = 99.99
    return round(v, 2)


def is_valid_range(key: str) -> bool:
    if key in RANGE_MS or key == "today":
        return True
    m = CUSTOM_RANGE_RE.fullmatch(key or "")
    return bool(m) and 1 <= int(m.group(1)) <= MAX_CUSTOM_HOURS


def range_cutoff_ms(range_key: str, now_ms: int) -> Optional[int]:
    """返回筛选下限 (ms); None 表示不过滤 (all)。today = 本地当天 00:00。"""
    if range_key == "today":
        lt = time.localtime(now_ms / 1000)
        midnight = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1))
        return int(midnight * 1000)
    m = CUSTOM_RANGE_RE.fullmatch(range_key or "")
    if m:
        return now_ms - int(m.group(1)) * 3_600_000
    span = RANGE_MS.get(range_key)
    return now_ms - span if span is not None else None


def pick_bucket_step(span_ms: int) -> int:
    for step in (
        600_000,
        3_600_000,
        3 * 3_600_000,
        6 * 3_600_000,
        86_400_000,
        7 * 86_400_000,
    ):
        if span_ms <= step * 120:
            return step
    return 30 * 86_400_000


def fmt_bucket_label(ts_ms: int, step_ms: int) -> str:
    lt = time.localtime(ts_ms / 1000)
    if step_ms < 86_400_000:
        return time.strftime("%m-%d %H:%M", lt)
    if step_ms < 7 * 86_400_000:
        return time.strftime("%m-%d", lt)
    return time.strftime("%Y-%m-%d", lt)


WS_UNKNOWN_KEY = "\x00unknown"
WS_UNKNOWN_LABEL = "(未知工作区)"


def ws_parts(ws: str) -> Tuple[str, List[str], str]:
    """工作区 -> (分组键, 展示用路径段, 完整路径)。"""
    if not ws:
        return WS_UNKNOWN_KEY, [WS_UNKNOWN_LABEL], ""
    full = str(ws).replace("/", "\\").rstrip("\\")
    segs = [s for s in full.split("\\") if s]
    if not segs:
        return WS_UNKNOWN_KEY, [WS_UNKNOWN_LABEL], ""
    return full.lower(), segs, full


def project_label(segs: List[str], all_segs: List[List[str]]) -> str:
    """展示名取末级目录; 重名时逐级补父目录区分。"""
    for depth in range(1, len(segs) + 1):
        label = "/".join(segs[-depth:])
        if sum(1 for o in all_segs if "/".join(o[-depth:]) == label) == 1:
            return label
    return "/".join(segs)


# ---------------------------------------------------------------------------
# 聚合输出构建
# ---------------------------------------------------------------------------

def build_payload(
    data_roots: Sequence[Path],
    range_key: str,
    models_filter: Optional[List[str]] = None,
    sessions_filter: Optional[List[str]] = None,
    subagent_mode: str = "separate",
    source_key: str = DEFAULT_SOURCE,
    now_ms: Optional[int] = None,
) -> dict:
    records_all, db_file_count = fetch_all(data_roots, subagent_mode=subagent_mode)
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    cutoff = range_cutoff_ms(range_key, now_ms)
    if cutoff is not None:
        records_all = [r for r in records_all if r["ts"] >= cutoff]
    span = (now_ms - cutoff) if cutoff is not None else None

    # 交叉筛选: 模型清单仅受会话筛选牵制, 会话清单仅受模型筛选牵制
    if sessions_filter is None:
        rows_for_models = records_all
    else:
        wanted_s = set(sessions_filter)
        rows_for_models = [r for r in records_all if r["effective_session_id"] in wanted_s]

    model_stats: Dict[str, dict] = {}
    for r in rows_for_models:
        mk = r["model"] or "unknown"
        st = model_stats.setdefault(mk, {"calls": 0, "output": 0})
        st["calls"] += 1
        st["output"] += r["outp"]
    available_models = [
        {"model": mk, "calls": st["calls"], "output": st["output"]}
        for mk, st in sorted(model_stats.items(), key=lambda x: (-x[1]["output"], -x[1]["calls"], x[0]))
    ]

    if models_filter is None:
        rows_for_sessions = records_all
    else:
        wanted_m = set(models_filter)
        rows_for_sessions = [r for r in records_all if (r["model"] or "unknown") in wanted_m]

    sess_stats: Dict[str, dict] = {}
    for r in rows_for_sessions:
        sid = r["effective_session_id"]
        st = sess_stats.get(sid)
        if st is None:
            st = sess_stats[sid] = {
                "title": r["session_title"] or sid[:8],
                "calls": 0,
                "tokens": 0,
                "last_ts": r["ts"],
                "is_subagent": r["is_subagent"] if subagent_mode == "separate" else False,
                "parent_session_id": r["parent_session_id"] if subagent_mode == "separate" else "",
                "subagent_type": r["subagent_type"] if subagent_mode == "separate" else "",
                "workspace_dir": r["ws"],
            }
        st["calls"] += 1
        st["tokens"] += r["inp"] + r["cr"] + r["outp"]
        if r["ts"] > st["last_ts"]:
            st["last_ts"] = r["ts"]

    available_sessions = [
        {
            "session_id": sid,
            "title": st["title"],
            "calls": st["calls"],
            "tokens": st["tokens"],
            "last_ts": st["last_ts"],
            "is_subagent": st["is_subagent"],
            "parent_session_id": st["parent_session_id"],
            "subagent_type": st["subagent_type"],
            "workspace_dir": st["workspace_dir"],
        }
        for sid, st in sorted(sess_stats.items(), key=lambda x: -x[1]["last_ts"])
    ]

    # 双侧联合筛选
    rows = records_all
    if models_filter is not None:
        wanted_m = set(models_filter)
        rows = [r for r in rows if (r["model"] or "unknown") in wanted_m]
    if sessions_filter is not None:
        wanted_s = set(sessions_filter)
        rows = [r for r in rows if r["effective_session_id"] in wanted_s]

    n = len(rows)
    sum_in = sum(r["inp"] for r in rows)
    sum_out = sum(r["outp"] for r in rows)
    sum_content = sum(r["content"] for r in rows)
    sum_thinking = sum(r["thinking"] for r in rows)
    sum_cr = sum(r["cr"] for r in rows)
    sum_dur = sum(r["dur_ms"] for r in rows)
    ttft_vals = [r["ttft_ms"] for r in rows if r["ttft_ms"] > 0]
    avg_ttft_ms = round(sum(ttft_vals) / len(ttft_vals)) if ttft_vals else 0
    hit_rate = pct_hit_rate(sum_cr, sum_in)
    tok_s = (sum_out / (sum_dur / 1000)) if sum_dur else 0.0
    thinking_pct = round(sum_thinking / sum_out * 100, 1) if sum_out else 0.0
    sessions = {r["effective_session_id"] for r in rows}

    sub_rows = [r for r in rows if r["is_subagent"]]
    sub_calls = len(sub_rows)
    sub_tokens = sum(r["inp"] + r["cr"] + r["outp"] for r in sub_rows)

    # 最近活跃上下文窗口占用 (优先取当前筛选结果中最近一条主会话调用, 无则取最后一条)
    active_context = None
    if rows:
        non_sub = [r for r in rows if not r["is_subagent"]]
        latest = non_sub[-1] if non_sub else rows[-1]
        ctx_used = latest.get("context_used") or (latest["inp"] + latest["cr"])
        ctx_limit = latest["context_limit"]
        ctx_pct = round(min(100.0, ctx_used / ctx_limit * 100), 1) if ctx_limit > 0 else 0.0
        active_context = {
            "session_id": latest["effective_session_id"],
            "title": latest["session_title"] or latest["effective_session_id"][:8],
            "model": latest["model"],
            "ts": latest["ts"],
            "time": time.strftime("%m-%d %H:%M:%S", time.localtime(latest["ts"] / 1000)),
            "context_used": ctx_used,
            "context_limit": ctx_limit,
            "context_pct": ctx_pct,
            "input_tokens": latest["inp"],
            "cache_read_tokens": latest["cr"],
        }

    # 时序分桶
    series = []
    split = {"labels": [], "models": []}
    if n:
        lo, hi = rows[0]["ts"], rows[-1]["ts"]
        span_ms = max(hi - lo, 1)
        step = pick_bucket_step(span_ms if span is None else min(span, span_ms))
        buckets: Dict[int, List[int]] = {}
        per_model: Dict[str, Dict[int, int]] = {}
        for r in rows:
            b = r["ts"] // step * step
            # [in, out, content, thinking, cr, calls, dur_ms, ttft_sum, ttft_cnt]
            d = buckets.setdefault(b, [0, 0, 0, 0, 0, 0, 0, 0, 0])
            d[0] += r["inp"]
            d[1] += r["outp"]
            d[2] += r["content"]
            d[3] += r["thinking"]
            d[4] += r["cr"]
            d[5] += 1
            d[6] += r["dur_ms"]
            if r["ttft_ms"] > 0:
                d[7] += r["ttft_ms"]
                d[8] += 1

            mk = r["model"] or "unknown"
            pm = per_model.setdefault(mk, {})
            pm[b] = pm.get(b, 0) + r["outp"]

        keys = sorted(buckets)
        for b in keys:
            d = buckets[b]
            series.append(
                {
                    "label": fmt_bucket_label(b, step),
                    "input": d[0],
                    "output": d[1],
                    "content": d[2],
                    "thinking": d[3],
                    "cache_read": d[4],
                    "calls": d[5],
                    "tok_s": round(d[1] / (d[6] / 1000), 1) if d[6] else 0,
                    "avg_ttft_ms": round(d[7] / d[8]) if d[8] else 0,
                }
            )
        models_sorted = sorted(per_model, key=lambda m: -sum(per_model[m].values()))
        split = {
            "labels": [fmt_bucket_label(b, step) for b in keys],
            "models": [
                {"model": m, "output": [per_model[m].get(b, 0) for b in keys]}
                for m in models_sorted
            ],
        }

    # 逐模型明细
    models_agg: Dict[str, dict] = {}
    for r in rows:
        mk = r["model"] or "unknown"
        m = models_agg.setdefault(
            mk,
            {
                "model": mk,
                "calls": 0,
                "input": 0,
                "output": 0,
                "content": 0,
                "thinking": 0,
                "cache_read": 0,
                "dur": 0,
                "ttft_sum": 0,
                "ttft_cnt": 0,
            },
        )
        m["calls"] += 1
        m["input"] += r["inp"]
        m["output"] += r["outp"]
        m["content"] += r["content"]
        m["thinking"] += r["thinking"]
        m["cache_read"] += r["cr"]
        m["dur"] += r["dur_ms"]
        if r["ttft_ms"] > 0:
            m["ttft_sum"] += r["ttft_ms"]
            m["ttft_cnt"] += 1

    model_list = []
    for m in sorted(
        models_agg.values(),
        key=lambda x: -(x["output"] + x["input"] + x["cache_read"]),
    ):
        model_list.append(
            {
                "model": m["model"],
                "calls": m["calls"],
                "input": m["input"],
                "output": m["output"],
                "content": m["content"],
                "thinking": m["thinking"],
                "cache_read": m["cache_read"],
                "hit_rate": pct_hit_rate(m["cache_read"], m["input"]),
                "avg_dur_ms": round(m["dur"] / m["calls"]) if m["calls"] else 0,
                "avg_ttft_ms": round(m["ttft_sum"] / m["ttft_cnt"]) if m["ttft_cnt"] else 0,
                "tok_s": round(m["output"] / (m["dur"] / 1000), 1) if m["dur"] else 0,
            }
        )

    # 最近 60 条调用明细
    recent = []
    for r in reversed(rows[-60:]):
        dur = r["dur_ms"]
        title = r["session_title"] or r["effective_session_id"] or ""
        recent.append(
            {
                "ts": r["ts"],
                "time": time.strftime("%m-%d %H:%M:%S", time.localtime(r["ts"] / 1000)),
                "model": r["model"] or "unknown",
                "session": (title[:24] + "…") if len(title) > 25 else title,
                "session_id": r["effective_session_id"],
                "turn_id": r["request_id"].split("-")[-1][:8] if "-" in r["request_id"] else str(r["idx"]),
                "input": r["inp"],
                "output": r["outp"],
                "content": r["content"],
                "thinking": r["thinking"],
                "cache_read": r["cr"],
                "dur_ms": dur,
                "ttft_ms": r["ttft_ms"],
                "tok_s": round(r["outp"] / (dur / 1000), 1) if dur else 0,
                "context_used": r.get("context_used") or (r["inp"] + r["cr"]),
                "context_limit": r["context_limit"],
                "is_subagent": r["is_subagent"],
                "subagent_type": r["subagent_type"],
                "tools": r["tools"],
            }
        )

    # 项目维度: 按工作区目录汇总 Top 8
    projects: Dict[str, dict] = {}
    for r in rows:
        key, segs, full = ws_parts(r["ws"])
        p = projects.get(key)
        if p is None:
            p = projects[key] = {
                "segs": segs,
                "dir": full,
                "calls": 0,
                "input": 0,
                "output": 0,
                "cache_read": 0,
            }
        p["calls"] += 1
        p["input"] += r["inp"]
        p["output"] += r["outp"]
        p["cache_read"] += r["cr"]

    top_projects = sorted(
        projects.values(),
        key=lambda x: -(x["input"] + x["output"] + x["cache_read"]),
    )[:8]
    all_segs = [p["segs"] for p in top_projects]
    project_list = [
        {
            "name": project_label(p["segs"], all_segs),
            "dir": p["dir"],
            "calls": p["calls"],
            "input": p["input"],
            "output": p["output"],
            "cache_read": p["cache_read"],
            "tokens": p["input"] + p["output"] + p["cache_read"],
        }
        for p in top_projects
    ]

    # 工具调用 Top 10
    tool_counter: Dict[str, int] = {}
    for r in rows:
        for name in r["tools"]:
            if name:
                tool_counter[name] = tool_counter.get(name, 0) + 1
    tool_list = [
        {"tool": k, "calls": v}
        for k, v in sorted(tool_counter.items(), key=lambda x: (-x[1], x[0]))[:10]
    ]

    return {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "range": range_key,
        "source": source_key,
        "subagent_mode": subagent_mode,
        "data_dirs": [str(p) for p in data_roots],
        "available_models": available_models,
        "overview": {
            "calls": n,
            "sessions": len(sessions),
            "input_tokens": sum_in,
            "output_tokens": sum_out,
            "content_tokens": sum_content,
            "thinking_tokens": sum_thinking,
            "thinking_pct": thinking_pct,
            "cache_read_tokens": sum_cr,
            "total_tokens": sum_in + sum_cr + sum_out,
            "hit_rate_pct": hit_rate,
            "avg_tok_s": round(tok_s, 1),
            "sum_dur_s": round(sum_dur / 1000, 1),
            "avg_ttft_ms": avg_ttft_ms,
            "subagent_calls": sub_calls,
            "subagent_tokens": sub_tokens,
        },
        "active_context": active_context,
        "series": series,
        "split": split,
        "models": model_list,
        "available_sessions": available_sessions,
        "session_files": db_file_count,
        "recent": recent,
        "projects": project_list,
        "tools": tool_list,
    }


def parse_ids(raw: str) -> Optional[List[str]]:
    """空串 -> None (不过滤); 哨兵 -> [] (显式空选, 页面 0 数据)。"""
    if raw == NONE:
        return []
    return [p.strip() for p in raw.split(",") if p.strip()] or None


def main(argv: Optional[Sequence[str]] = None) -> None:
    ap = argparse.ArgumentParser(description="agy-monitor local usage collector")
    ap.add_argument(
        "--range",
        default="all",
        dest="range_key",
        help="all | today | 1h | 12h | 24h | 7d | 30d | <N>h(1..8760)",
    )
    ap.add_argument("--models", default="", help=f"逗号分隔的模型列表, 留空为全部, {NONE} 为空选")
    ap.add_argument("--sessions", default="", help=f"逗号分隔的会话 id 列表, 留空为全部, {NONE} 为空选")
    ap.add_argument(
        "--source",
        default=DEFAULT_SOURCE,
        choices=list(SOURCE_DIRS.keys()),
        help="数据源快捷选择: ide(默认, AGY 桌面端) | t3(T3 Code) | acp(Zed ACP) | cli | all",
    )
    ap.add_argument(
        "--data-dir",
        action="append",
        default=[],
        help="自定义数据根目录 (默认 ~/.gemini/antigravity, 可多次指定或逗号分隔)",
    )
    ap.add_argument(
        "--subagents",
        default="separate",
        choices=["separate", "merge", "exclude"],
        help="子智能体处理方式: separate(独立展示, 默认) | merge(合并入父会话) | exclude(排除)",
    )
    args = ap.parse_args(argv)

    def write_json_stdout(obj: dict) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        if hasattr(sys.stdout, "buffer"):
            sys.stdout.buffer.write(raw)
            sys.stdout.buffer.flush()
        else:
            sys.stdout.write(raw.decode("utf-8"))

    def emit(obj: dict, code: int) -> None:
        write_json_stdout(obj)
        sys.exit(code)

    rng = args.range_key if is_valid_range(args.range_key) else "all"
    models = parse_ids(args.models)
    sessions = parse_ids(args.sessions)
    data_roots = resolve_data_dirs(args.data_dir, args.source)

    if args.data_dir and not any(p.exists() for p in data_roots):
        emit({"error": f"data directory not found: {', '.join(str(p) for p in data_roots)}"}, 1)

    try:
        payload = build_payload(
            data_roots=data_roots,
            range_key=rng,
            models_filter=models,
            sessions_filter=sessions,
            subagent_mode=args.subagents,
            source_key=args.source,
        )
    except Exception as exc:
        emit({"error": str(exc)}, 1)

    write_json_stdout(payload)


if __name__ == "__main__":
    main()
