# agy-monitor — Antigravity & T3 Code Token 用量与性能看板

> **自用项目说明**：本项目为个人日常自用工具，主要按个人使用习惯在 Windows 环境下开发与调试（兼容 macOS/Linux），现按现状开源分享给有同样需求的朋友参考或自用。

近实时本地看板，统计在 **AGY 桌面端（默认首选）**、**T3 Code**、**Zed ACP** 及 **CLI** 中使用 **Google Antigravity**（以及 T3 Code 内其他驱动）时的 Token 用量、上下文占用、模型对比与生成速率（`tok/s`）。

全部数据来自本地 `~/.gemini/antigravity*` 与 `~/.t3/userdata`（只读快照，不锁库、不联网、不读取任何鉴权密钥），后端为零依赖 Python，服务为零依赖 Node.js。

## 界面预览

<table>
  <tr>
    <td width="420" align="center" valign="top">
      <a href="docs/ui.png">
        <img src="docs/ui.png" alt="agy-monitor 看板界面长截图" width="400" />
      </a>
      <br />
      <sub>点击图片可查看原尺寸长截图（930×2603）</sub>
    </td>
    <td valign="top">
      <h3>核心功能</h3>
      <ul>
        <li><strong>KPI 指标方块</strong>：Token 消耗、输入、输出、思考、缓存读取、缓存命中率、请求次数、输出速度、平均首字延迟（TTFT）。</li>
        <li><strong>活跃上下文指示条</strong>：实时展示活跃会话上下文窗口占用（<code>input + cache_read</code> / 上下文上限）。</li>
        <li><strong>可视化图表</strong>：Token 消耗时序（聚合 / 按模型拆分）、模型对比、项目工作区 Top 8、工具调用 Top 10、速度趋势、最近调用明细。</li>
        <li><strong>多维筛选</strong>：时间范围预设（<code>today / 1h / 12h / 24h / 7d / 30d / all / &lt;N&gt;h</code>）、模型与会话双向联动筛选、数据源切换（<code>AGY 桌面端 / T3 Code / Zed ACP / CLI / 全部</code>）、子代理归因方式（独立 / 合并 / 排除）。</li>
        <li><strong>实用体验</strong>：一键<strong>「打码」</strong>（高斯模糊隐藏所有会话标题，方便截图分享）、卡片与 KPI 拖拽排序/隐藏、5s/10s/30s 自动刷新、深浅色主题、布局与筛选偏好本地持久化。</li>
      </ul>
      <h3>指标口径</h3>
      <ul>
        <li><code>tok/s = Σ 输出 Token / Σ 请求耗时</code>（按耗时加权，含首字延迟与思考时间）。</li>
        <li>输出 Token 包含思考 Token；Gemini 类模型会上报「正文 / 思考」拆分，<strong>Claude 类模型不上报拆分</strong>（此时思考 Token 显示 <code>—</code>）。</li>
        <li>缓存命中率 = <code>cache_read / (cache_read + input)</code>，有新输入时封顶 99.99%。</li>
        <li>单个会话库损坏或被占用时自动跳过，不影响其余统计。</li>
      </ul>
    </td>
  </tr>
</table>

## 快速开始

环境要求：Node.js 18+、Python 3.8+，Windows 下推荐已装 Edge 或 Chrome。

```bat
start-monitor.bat                  :: 启动服务(若未运行) 并用 Edge/Chrome --app 打开独立小窗
start-monitor.bat --no-window      :: 只启动服务, 自行用浏览器打开 http://127.0.0.1:18790
start-monitor.bat --width 480 --height 900   :: 窄窗, 方便停靠在编辑器旁
start-monitor.bat --port 18800     :: 自定义端口
start-monitor.bat --stop           :: 停止由启动器启动的服务
```

也可以用 npm：`npm run app` / `npm run stop` / `npm start`（前台运行服务）/ `npm test`。

环境变量：`AGY_DATA_DIR`（默认数据源目录，默认 `~/.gemini/antigravity`）、`T3_USERDATA_DIR`（T3 Code 数据目录，默认 `~/.t3/userdata`）、`AGY_MONITOR_PORT`（默认 `18790`）、`AGY_MONITOR_HOST`（默认 `127.0.0.1`）。

偏好配置文件默认保存在 `<数据目录>/agy-monitor-prefs.json`。

## 目录结构

```text
agy-monitor/
├── start-monitor.bat          # Windows 一键启动 (调用 scripts/launch.mjs)
├── scripts/launch.mjs         # 启动器: 后台起服务 + 打开 --app 小窗 / 停止服务
├── app/
│   ├── client/                # index.html 单页看板 + 本地 echarts.min.js
│   └── node/
│       ├── api.py             # Python 数据后端: 解析 conversations/*.db 与 brain/*/transcript.jsonl
│       └── server.mjs         # Node HTTP 服务: /dashboard /api/data /api/prefs /api/health
├── docs/
│   ├── DATA_SCHEMA.md         # antigravity-acp SQLite/Protobuf/JSONL 字段映射 (已实测)
│   └── ui.png                 # 看板界面长截图
├── tests/                     # Python unittest + Node test
├── AGENTS.md                  # 给开发 Agent 的架构指引
└── package.json
```

## 开发与测试

```bash
npm test                 # 等价于 python -m unittest discover -s tests + node --test tests/*.mjs
python app/node/api.py --range 24h     # 直接查看后端 JSON 输出
```

## 路线图

已完成：数据后端、HTTP 服务、前端看板（含上下文进度条 / 思考 Token / TTFT / 子智能体 / T3 Code 支持 / 标题打码）、一键启动器。

已放弃：`skills/usage-query` Agent 技能（不再计划实现）。

可选后续：`pywebview` 置顶小窗、终端精简概览模式、前端自动化测试。

## 参考与致谢

- 架构设计与采集后端参考自个人项目：**[mCode-monitor](https://github.com/yanhy2000/mCode-monitor)**
- 看板 UI 布局与交互风格借鉴自：**[zcode-monitor](https://github.com/yiyanwannian/zcode-monitor)**（`mCode-monitor` 的界面布局同样参考自该项目）

## 许可证

[MIT License](LICENSE)
