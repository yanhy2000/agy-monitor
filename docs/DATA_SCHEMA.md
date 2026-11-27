# Antigravity (`antigravity-acp`) 本地数据结构与字段映射

本文档记录了在 Windows 下通过 Zed 调用 `agy`（Antigravity ACP）时的真实本地数据存储格式，供开发 `api.py` 数据采集后端时直接对照使用。

---

## 1. 数据根目录

默认首选路径（Windows，AGY 桌面端 `--source ide`）：
```text
C:\Users\<用户名>\.gemini\antigravity\
```
其他支持的数据源：
- **T3 Code (`--source t3`)**：`C:\Users\<用户名>\.t3\userdata\`
  - 内嵌 Antigravity 实例：`providers\antigravity\<instance_hash>\antigravity-acp\`（目录结构与下方 `conversations/` + `brain/` 完全一致）
  - 编排状态库：`statev2.sqlite`（`projection_projects`、`orchestration_v2_projection_threads`、`orchestration_v2_projection_provider_threads` 提供中文会话标题、真实项目工作区与子代理血缘；`orchestration_v2_projection_provider_turns` + `orchestration_v2_projection_turn_items` 提供 T3 Code 内 OpenCode / Codex / Claude 等其他驱动的轮次 Token 与工具调用统计；`turnTokenUsage.inputTokens` 含 `cachedInputTokens`，故新增输入 `inp = max(0, inputTokens - cachedInputTokens)`）。
- **Zed ACP (`--source acp`)**：`C:\Users\<用户名>\.gemini\antigravity-acp\`
- **Antigravity CLI (`--source cli`)**：`C:\Users\<用户名>\.gemini\antigravity-cli\`

核心子目录：
1. **`conversations/`**：存放每个会话的 SQLite 数据库与工作区元数据
   - `<session_id>.db`（含 `-wal`、`-shm`）：SQLite 数据库，包含精确到**纳秒级**的请求耗时、模型名称、思考 Token 与输出 Token 拆分。
   - `<session_id>.meta`：JSON 文件，包含该会话的工作区路径 `cwd`。
   - `subagents/<parent_session_id>/<subagent_session_id>.db`：子智能体会话数据库。
2. **`brain/`**：存放每个会话的明文 JSONL 轨迹与产物
   - `<session_id>/.system_generated/logs/transcript.jsonl`：结构化步骤日志（含每次模型响应的 Token 统计、工具调用名称及秒级时间戳）。
   - `<session_id>/.system_generated/logs/transcript_full.jsonl`：未截断的完整日志（适合提取首条 `USER_INPUT` 作为会话标题）。

---

## 2. 数据源详情与字段提取方案

### 2.1 会话工作区映射：`conversations/<session_id>.meta`
格式为标准 JSON：
```json
{
  "cwd": "D:\\Workspace\\example-project",
  "mode_id": "yolo",
  "allowed_tools_workspace": "D:\\Workspace\\example-project",
  "additional_directories": []
}
```
- **用途**：对应 `mCode-monitor` 中的 `s.workspace_dir`（用于统计「项目用量排行」Top 8）。

### 2.2 明文轨迹日志：`brain/<session_id>/.system_generated/logs/transcript.jsonl`
每行一个 JSON 对象：
- **用户提问步骤（用于提取会话标题 `session_title`）**：
  - `type == "USER_INPUT"`（通常为 `step_index: 0`）：读取 `content`（去除 `<USER_REQUEST>` 标签后截取前 24 个字符作为会话标题）。
- **模型推理步骤（`type == "PLANNER_RESPONSE"`）**：
  ```json
  {
    "step_index": 52,
    "source": "MODEL",
    "type": "PLANNER_RESPONSE",
    "status": "DONE",
    "created_at": "2026-11-14T05:25:03Z",
    "input_tokens": 3061,
    "cache_read_tokens": 70117,
    "output_tokens": 364,
    "tool_calls": [
      {
        "id": "call_...",
        "name": "run_command",
        "args": { ... }
      }
    ]
  }
  ```
  - **可直接获取**：`input_tokens`、`cache_read_tokens`、`output_tokens`、`created_at`（秒级 UTC 时间）、以及 `tool_calls[].name`（用于「工具调用统计」Top 10）。
  - **局限**：`transcript.jsonl` 不包含模型名称（如 `gemini-3.8-flash-high`）和毫秒级请求耗时（`request_duration_ms`）。这两项存储在 `<session_id>.db` 的 `gen_metadata` 表中。

### 2.3 SQLite 精确性能与模型元数据：`conversations/<session_id>.db` -> `gen_metadata` 表

表结构：
```sql
CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB, size INTEGER DEFAULT 0);
```
其中 `data` 是 Protobuf 编码的二进制数据（纯 Python 30 行 `decode_varint` 即可零依赖解析，无需安装 `protobuf` 库）。

#### `gen_metadata.data` Protobuf 实测字段结构（已在真实库验证）：
顶层 `Field 1`（Submessage）对应单次模型生成的完整遥测信息（与 `transcript.jsonl` 中的 `PLANNER_RESPONSE` 按顺序一一对应，且 `Field 20` 键值表里的 `last_step_index` 明确记录了对应的 step 索引）：

| Protobuf 路径 (Field 1 下) | 类型 | 含义与实测示例 | 对应 `mCode-monitor` 字段 |
| :--- | :--- | :--- | :--- |
| `Field 4 -> Field 2` | `varint` | `input_tokens`（新增输入 Token，如 `2374`） | `inp` (`input_tokens`) |
| `Field 4 -> Field 3` | `varint` | `output_tokens`（总输出 Token，如 `2975`） | `outp` (`output_tokens`) |
| `Field 4 -> Field 5` | `varint` | `cache_read_tokens`（命中缓存 Token，如 `20012`） | `cr` (`cache_read`) |
| `Field 4 -> Field 9` | `varint` | 正式回复输出 Token（如 `2488`） | 可选扩展：拆分思考与正文 |
| `Field 4 -> Field 10` | `varint` | 思考（Thinking）Token（如 `487`，满足 `F9 + F10 = F3`） | 可选扩展：思考 Token 占比 |
| `Field 9 -> Field 4` | `Timestamp` (`F1`=sec, `F2`=nanos) | 请求精确时间戳（Unix 秒 + 纳秒） | `ts` (`created_at_ms`) |
| `Field 9 -> Field 10 -> Field 1` | `varint` | 当前上下文窗口估算值 / 预算基准 | 可选扩展：当前上下文容量监控 |
| `Field 11` | `Duration` (`F1`=sec, `F2`=nanos) | **模型端到端生成耗时**（如 `18s 443353000ns` = `18443 ms`） | `dur` (`request_duration_ms`) |
| `Field 12` | `Duration` (`F1`=sec, `F2`=nanos) | 首字延迟 TTFT / 预处理耗时 | 可选扩展：TTFT 统计 |
| `Field 19` | `string` | 基础模型路由标识（如 `"gemini-3.8-flash-n"`） | 备选模型名 |
| `Field 21` | `string` | **实际调用的具体模型名**（如 `"gemini-3.8-flash-high"`） | `model` |
| `Field 20` (repeated) | `KeyValue` (`F1`=key, `F2`=val) | 包含 `request_id`（可用于去重）、`last_step_index`、`trajectory_id`、`model_enum` 等 | `msg_id` (`request_id`) |

> **关键发现**：通过解析 `gen_metadata` 的 `Field 11`（精确到纳秒的 Duration）和 `Field 21`（模型名），我们不仅能 100% 还原 `mCode-monitor` 所需的毫秒级 `dur_ms` 和真实 `tok/s`，还能顺带拿到 `mCode-monitor` 没有的 **Thinking Token 拆分** 与 **TTFT（首字延迟）**！

---

## 3. 与 `mCode-monitor` 的指标映射对照表

| `mCode-monitor` 字段 | `agy-monitor` 数据来源 |
| :--- | :--- |
| `ts` (毫秒时间戳) | `gen_metadata` 的 `F1.F9.F4` (`sec * 1000 + nanos // 1_000_000`) 或 `transcript.jsonl` 的 `created_at` |
| `model` | `gen_metadata` 的 `F1.F21`（回退 `F1.F19` 或 `"unknown"`） |
| `session_id` | `<session_id>`（文件名/目录名 UUID） |
| `turn_id` / `msg_id` | `gen_metadata` 的 `request_id`（如 `<uuid>-20`）或 `<session_id>:<step_index>` |
| `inp` (`input_tokens`) | `gen_metadata` `F1.F4.F2` 或 `transcript.jsonl` `input_tokens` |
| `outp` (`output_tokens`) | `gen_metadata` `F1.F4.F3` 或 `transcript.jsonl` `output_tokens` |
| `cr` (`cache_read`) | `gen_metadata` `F1.F4.F5` 或 `transcript.jsonl` `cache_read_tokens` |
| `dur` (`request_duration_ms`) | `gen_metadata` `F1.F11` (`sec * 1000 + nanos // 1_000_000`) |
| `session_title` | `transcript_full.jsonl`（或 `transcript.jsonl`）首条 `USER_INPUT` 的文本摘要 |
| `ws` (`workspace_dir`) | `conversations/<session_id>.meta` 中的 `cwd` |
| `tools` | `transcript.jsonl` 中对应 `PLANNER_RESPONSE` 的 `tool_calls[].name` |
