#!/usr/bin/env node
/**
 * agy-monitor 本地 HTTP 服务:
 *  - 提供 /dashboard (单页看板) 与 /echarts.min.js
 *  - /api/data 串行调度 python api.py (stdout JSON), 带 2s 内存缓存与客户端断连取消
 *  - /api/prefs 串行读-改-写 + 原子 rename 持久化用户筛选与布局偏好
 *  - /api/health 服务健康检查
 */

import { execFile, spawn } from 'node:child_process';
import { statSync } from 'node:fs';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import os from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const DEFAULT_PROJECT_ROOT = resolve(__dirname, '..', '..');
const SERVER_MTIME_MS = (() => {
  try { return Math.round(statSync(__filename).mtimeMs); } catch { return 0; }
})();

/** 显式空选哨兵: 与 api.py / index.html 保持一致 */
export const NONE = '__none__';

export const PREF_CARDS = ['main', 'model', 'proj', 'tool', 'speed', 'recent'];
export const PREF_KPIS = ['total', 'input', 'output', 'thinking', 'cache', 'hit', 'calls', 'speed', 'ttft'];
export const PREF_INTERVALS = [0, 5, 10, 30];
export const PREF_THEMES = ['auto', 'light', 'dark'];
export const PREF_SOURCES = ['ide', 't3', 'acp', 'cli', 'all'];
export const PREF_SUBAGENTS = ['separate', 'merge', 'exclude'];

const RANGE_PRESETS = ['today', '1h', '12h', '24h', '7d', '30d', 'all'];
const CUSTOM_RANGE_RE = /^(\d+)h$/;
const MAX_CUSTOM_HOURS = 8760;

const QUERY_TIMEOUT_MS = 30_000;
const CACHE_TTL_MS = 2_000;
const CACHE_MAX = 24;
const MAX_OUTPUT_BYTES = 20 * 1024 * 1024;

const PYTHON_CANDIDATES = process.platform === 'win32'
  ? [['python'], ['py', '-3']]
  : [['python3'], ['python']];

function probeCommand(cmd) {
  return new Promise((resolveProbe) => {
    try {
      execFile(
        cmd[0],
        [...cmd.slice(1), '--version'],
        { timeout: 5000, windowsHide: true, encoding: 'utf8' },
        (err) => resolveProbe(!err),
      );
    } catch {
      resolveProbe(false);
    }
  });
}

let pythonCmdPromise = null;
function pickPython() {
  if (!pythonCmdPromise) {
    pythonCmdPromise = (async () => {
      for (const cmd of PYTHON_CANDIDATES) {
        if (await probeCommand(cmd)) return cmd;
      }
      return PYTHON_CANDIDATES[0];
    })();
  }
  return pythonCmdPromise;
}

export function normalizeRange(raw) {
  if (typeof raw !== 'string') return null;
  if (RANGE_PRESETS.includes(raw)) return raw;
  const m = CUSTOM_RANGE_RE.exec(raw);
  if (m) {
    const h = Number(m[1]);
    if (Number.isInteger(h) && h >= 1 && h <= MAX_CUSTOM_HOURS) return raw;
  }
  return null;
}

export function sanitizePrefs(input) {
  const out = {};
  if (!input || typeof input !== 'object') return out;

  if (input.models === null || input.models === 'none') out.models = input.models;
  else if (Array.isArray(input.models)) {
    out.models = input.models.filter((x) => typeof x === 'string').slice(0, 50);
  }

  if (input.sessions === null || input.sessions === 'none') out.sessions = input.sessions;
  else if (Array.isArray(input.sessions)) {
    out.sessions = input.sessions.filter((x) => typeof x === 'string').slice(0, 50);
  }

  const range = normalizeRange(input.range);
  if (range) out.range = range;
  if (PREF_INTERVALS.includes(input.interval)) out.interval = input.interval;
  if (PREF_THEMES.includes(input.theme)) out.theme = input.theme;
  if (PREF_SOURCES.includes(input.source)) out.source = input.source;
  if (PREF_SUBAGENTS.includes(input.subagents)) out.subagents = input.subagents;
  if (typeof input.maskTitles === 'boolean') out.maskTitles = input.maskTitles;

  if (input.collapsed && typeof input.collapsed === 'object' && !Array.isArray(input.collapsed)) {
    const c = {};
    for (const id of PREF_CARDS) {
      if (typeof input.collapsed[id] === 'boolean') c[id] = input.collapsed[id];
    }
    out.collapsed = c;
  }

  const pickList = (arr, allow) => {
    if (!Array.isArray(arr)) return null;
    const seen = new Set();
    const order = [];
    for (const id of arr) {
      if (allow.includes(id) && !seen.has(id)) {
        seen.add(id);
        order.push(id);
      }
    }
    return order;
  };

  const order = pickList(input.order, PREF_CARDS);
  if (order !== null) out.order = order;
  const kpis = pickList(input.kpis, PREF_KPIS);
  if (kpis !== null) out.kpis = kpis;

  return out;
}

function defaultDataDir() {
  const env = (process.env.AGY_DATA_DIR || '').trim();
  if (env) return resolve(env);
  return join(os.homedir(), '.gemini', 'antigravity');
}

function injectHtmlPlaceholders(rawHtml, version) {
  let html = rawHtml.replaceAll('__VERSION__', version);
  for (const [ph, list] of [
    ['__CARD_IDS__', PREF_CARDS],
    ['__KPI_KEYS__', PREF_KPIS],
  ]) {
    if (!html.includes(ph)) {
      throw new Error(`client placeholder ${ph} not found in index.html`);
    }
    html = html.replace(ph, JSON.stringify(list));
  }
  return html;
}

export async function startServer(options = {}) {
  const projectRoot = options.projectRoot ? resolve(options.projectRoot) : DEFAULT_PROJECT_ROOT;
  const clientRoot = options.clientRoot ? resolve(options.clientRoot) : join(projectRoot, 'app', 'client');
  const apiPyPath = options.apiPyPath ? resolve(options.apiPyPath) : join(projectRoot, 'app', 'node', 'api.py');
  const dataDir = options.dataDir ? resolve(options.dataDir) : defaultDataDir();
  const prefsPath = options.prefsPath
    ? resolve(options.prefsPath)
    : join(dataDir, 'agy-monitor-prefs.json');
  const host = options.host ?? process.env.AGY_MONITOR_HOST ?? '127.0.0.1';
  const port = Number.isInteger(options.port)
    ? options.port
    : Number(process.env.PORT || process.env.AGY_MONITOR_PORT || 18790);

  let version = '0.1.0';
  try {
    const pkg = JSON.parse(await readFile(join(projectRoot, 'package.json'), 'utf8'));
    if (pkg && typeof pkg.version === 'string') version = pkg.version;
  } catch { /* ignore */ }

  const startedAt = Date.now();

  // ---- 偏好持久化 ----
  async function readPrefs() {
    try {
      const raw = await readFile(prefsPath, 'utf8');
      const obj = JSON.parse(raw);
      return obj && typeof obj === 'object' ? obj : {};
    } catch {
      return {};
    }
  }

  let prefsOp = Promise.resolve();
  async function mergePrefs(patch) {
    const next = prefsOp.then(async () => {
      const merged = { ...(await readPrefs()), ...sanitizePrefs(patch) };
      await mkdir(dirname(prefsPath), { recursive: true });
      const tmp = `${prefsPath}.${process.pid}.tmp`;
      await writeFile(tmp, JSON.stringify(merged, null, 2), 'utf8');
      await rename(tmp, prefsPath);
      return merged;
    });
    prefsOp = next.catch(() => {});
    return next;
  }

  function readBody(req, limit = 8192) {
    return new Promise((resolveBody, rejectBody) => {
      let data = '';
      req.on('data', (chunk) => {
        data += chunk;
        if (data.length > limit) {
          rejectBody(new Error('body too large'));
          req.destroy();
        }
      });
      req.on('end', () => resolveBody(data));
      req.on('error', rejectBody);
    });
  }

  // ---- Python 子进程调度与缓存 ----
  const activeChildren = new Set();
  let disposed = false;
  let queue = Promise.resolve();
  const cache = new Map();

  async function runPython(args, onSpawn) {
    const cmd = await pickPython();
    return new Promise((resolveRun, rejectRun) => {
      let proc;
      try {
        proc = spawn(cmd[0], [...cmd.slice(1), apiPyPath, ...args], {
          cwd: projectRoot,
          windowsHide: true,
          env: { ...process.env, PYTHONUTF8: '1', PYTHONIOENCODING: 'utf-8' },
          stdio: ['ignore', 'pipe', 'pipe'],
        });
      } catch (err) {
        rejectRun(err);
        return;
      }
      activeChildren.add(proc);
      if (onSpawn) {
        onSpawn(() => {
          try { proc.kill(); } catch { /* 已退出 */ }
        });
      }

      let out = '';
      let errText = '';
      let settled = false;
      const finish = (err, payload) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        activeChildren.delete(proc);
        if (err) rejectRun(err);
        else resolveRun(payload);
      };

      const timer = setTimeout(() => {
        try { proc.kill(); } catch { /* 已退出 */ }
        finish(new Error('query timeout'));
      }, QUERY_TIMEOUT_MS);

      proc.stdout.setEncoding('utf8');
      proc.stdout.on('data', (chunk) => {
        if (out.length < MAX_OUTPUT_BYTES) out += chunk;
      });
      proc.stderr.setEncoding('utf8');
      proc.stderr.on('data', (chunk) => {
        errText += chunk;
      });
      proc.on('error', (err) => finish(err));
      proc.on('close', (code) => {
        if (code === 0) {
          try {
            finish(null, JSON.parse(out));
          } catch (e) {
            finish(new Error(`bad payload: ${e.message}`));
          }
        } else {
          const hint = (out || errText || '').trim().slice(0, 300);
          finish(new Error(`backend exit ${code}: ${hint}`));
        }
      });
    });
  }

  function queryBackend({ rangeKey, models = null, sessions = null, source = 'ide', subagents = 'separate' }) {
    const ms = models === null ? '' : (models.length ? models.join(',') : NONE);
    const ss = sessions === null ? '' : (sessions.length ? sessions.join(',') : NONE);
    const key = `${rangeKey}|${ms}|${ss}|${source}|${subagents}`;

    const hit = cache.get(key);
    if (hit && !hit.dead && Date.now() - hit.at < CACHE_TTL_MS) {
      hit.waiters++;
      return hit;
    }

    const entry = { at: Date.now(), waiters: 1, dead: false, done: false, kill: null, promise: null };
    entry.promise = queue.then(() => {
      if (entry.dead) throw new Error('canceled');
      const cliArgs = [
        '--range', rangeKey,
        '--models', ms,
        '--sessions', ss,
        '--source', source,
        '--subagents', subagents,
      ];
      if (options.dataDir) {
        cliArgs.push('--data-dir', dataDir);
      }
      return runPython(cliArgs, (kill) => { entry.kill = kill; });
    });

    entry.promise.then(() => { entry.done = true; }, () => { entry.done = true; });
    cache.set(key, entry);
    if (cache.size > CACHE_MAX) {
      for (const k of cache.keys()) {
        cache.delete(k);
        if (cache.size <= CACHE_MAX) break;
      }
    }
    entry.promise.catch(() => {
      if (cache.get(key) === entry) cache.delete(key);
    });
    queue = entry.promise.catch(() => {});
    return entry;
  }

  function sendJson(res, code, obj) {
    if (res.destroyed) return;
    const body = JSON.stringify(obj);
    res.writeHead(code, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
    });
    res.end(body);
  }

  async function loadDashboardHtml() {
    const raw = await readFile(join(clientRoot, 'index.html'), 'utf8');
    return injectHtmlPlaceholders(raw, version);
  }

  // ---- HTTP 服务 ----
  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');

    if (req.method === 'GET' && url.pathname === '/') {
      res.writeHead(302, { location: '/dashboard', 'cache-control': 'no-store' });
      res.end();
      return;
    }

    if (req.method === 'GET' && url.pathname === '/dashboard') {
      try {
        const html = await loadDashboardHtml();
        res.writeHead(200, {
          'content-type': 'text/html; charset=utf-8',
          'cache-control': 'no-store',
        });
        res.end(html);
      } catch (err) {
        sendJson(res, err.code === 'ENOENT' ? 503 : 500, {
          error: `dashboard unavailable: ${err.message}`,
        });
      }
      return;
    }

    if (req.method === 'GET' && url.pathname === '/echarts.min.js') {
      try {
        const js = await readFile(join(clientRoot, 'echarts.min.js'));
        res.writeHead(200, {
          'content-type': 'application/javascript; charset=utf-8',
          'cache-control': 'public, max-age=86400',
        });
        res.end(js);
      } catch (err) {
        sendJson(res, err.code === 'ENOENT' ? 404 : 500, {
          error: `echarts.min.js unavailable: ${err.message}`,
        });
      }
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/health') {
      sendJson(res, 200, {
        ok: true,
        version,
        uptime_s: Math.round((Date.now() - startedAt) / 1000),
        sources: PREF_SOURCES,
        server_mtime: SERVER_MTIME_MS,
      });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/prefs') {
      readPrefs()
        .then((prefs) => sendJson(res, 200, prefs))
        .catch((err) => sendJson(res, 500, { error: err.message }));
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/prefs') {
      readBody(req)
        .then((text) => mergePrefs(JSON.parse(text || '{}')))
        .then((prefs) => sendJson(res, 200, prefs))
        .catch((err) => sendJson(res, 400, { error: err.message }));
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/data') {
      const rawRange = url.searchParams.get('range') ?? 'all';
      const rangeKey = normalizeRange(rawRange) ?? 'all';

      const rawModels = url.searchParams.get('models');
      let models = null;
      if (rawModels === NONE) models = [];
      else if (rawModels) models = rawModels.split(',').map((s) => s.trim()).filter(Boolean);

      const rawSessions = url.searchParams.get('sessions');
      let sessions = null;
      if (rawSessions === NONE) sessions = [];
      else if (rawSessions) sessions = rawSessions.split(',').map((s) => s.trim()).filter(Boolean);

      const rawSource = url.searchParams.get('source') ?? 'ide';
      const source = PREF_SOURCES.includes(rawSource) ? rawSource : 'ide';

      const rawSubagents = url.searchParams.get('subagents') ?? 'separate';
      const subagents = PREF_SUBAGENTS.includes(rawSubagents) ? rawSubagents : 'separate';

      const entry = queryBackend({ rangeKey, models, sessions, source, subagents });
      res.on('close', () => {
        if (res.writableEnded) return;
        entry.waiters--;
        if (entry.waiters > 0 || entry.done) return;
        entry.dead = true;
        if (entry.kill) entry.kill();
      });

      entry.promise
        .then((payload) => sendJson(res, 200, payload))
        .catch(async (err) => {
          const hint = /ENOENT/i.test(String(err.message))
            ? ` (python unavailable, tried: ${(await pickPython()).join(' ')}; install Python 3.8+)`
            : '';
          sendJson(res, 502, { error: `backend unavailable: ${err.message}${hint}` });
        });
      return;
    }

    sendJson(res, 404, { error: 'not_found' });
  });

  // 避开 5s 自动刷新与 Node 默认 5s keepAliveTimeout 的竞态
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 70_000;

  await new Promise((resolveListen, rejectListen) => {
    const onError = (err) => rejectListen(err);
    server.once('error', onError);
    server.listen(port, host, () => {
      server.off('error', onError);
      resolveListen();
    });
  });

  const addr = server.address();
  const actualPort = typeof addr === 'object' && addr ? addr.port : port;
  const baseUrl = `http://${host}:${actualPort}`;

  const dispose = async () => {
    if (disposed) return;
    disposed = true;
    for (const proc of activeChildren) {
      try { proc.kill(); } catch { /* 已退出 */ }
    }
    activeChildren.clear();
    await new Promise((resolveClose) => server.close(() => resolveClose()));
  };

  return { server, host, port: actualPort, baseUrl, dispose, queryBackend };
}

function parseCliArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--port' && argv[i + 1]) {
      const p = Number(argv[++i]);
      if (Number.isInteger(p) && p >= 0 && p <= 65535) opts.port = p;
    } else if (a === '--host' && argv[i + 1]) {
      opts.host = argv[++i];
    } else if (a === '--data-dir' && argv[i + 1]) {
      opts.dataDir = argv[++i];
    } else if (a === '--prefs-path' && argv[i + 1]) {
      opts.prefsPath = argv[++i];
    }
  }
  return opts;
}

const isMain = process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url;
if (isMain) {
  const opts = parseCliArgs(process.argv.slice(2));
  startServer(opts)
    .then(({ baseUrl, dispose }) => {
      console.log(`agy-monitor listening at ${baseUrl}/dashboard`);
      const shutdown = async () => {
        await dispose();
        process.exit(0);
      };
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
    })
    .catch((err) => {
      console.error(`failed to start agy-monitor: ${err.message}`);
      process.exit(1);
    });
}
