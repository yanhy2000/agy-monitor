#!/usr/bin/env node
/**
 * agy-monitor 启动器:
 *   node scripts/launch.mjs                 # 若服务未运行则后台启动, 然后用 Edge/Chrome --app 打开独立小窗
 *   node scripts/launch.mjs --no-window     # 只启动服务
 *   node scripts/launch.mjs --port 18800    # 自定义端口
 *   node scripts/launch.mjs --width 480 --height 900
 *   node scripts/launch.mjs --restart       # 重启服务后再打开窗口
 *   node scripts/launch.mjs --stop          # 停止由本启动器启动的服务
 */
import { spawn } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const SERVER = join(ROOT, 'app', 'node', 'server.mjs');
const STATE_DIR = join(os.tmpdir(), 'agy-monitor');

export function parseArgs(argv, env = process.env) {
  const opts = {
    port: Number(env.AGY_MONITOR_PORT) || 18790,
    host: env.AGY_MONITOR_HOST || '127.0.0.1',
    width: 560,
    height: 900,
    noWindow: false,
    restart: false,
    stop: false,
  };
  const intArg = (v, lo, hi) => {
    const n = Number(v);
    return Number.isInteger(n) && n >= lo && n <= hi ? n : null;
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--no-window') opts.noWindow = true;
    else if (a === '--restart') opts.restart = true;
    else if (a === '--stop') opts.stop = true;
    else if (a === '--host' && argv[i + 1]) opts.host = argv[++i];
    else if (a === '--port' && argv[i + 1]) opts.port = intArg(argv[++i], 1, 65535) ?? opts.port;
    else if (a === '--width' && argv[i + 1]) opts.width = intArg(argv[++i], 200, 10000) ?? opts.width;
    else if (a === '--height' && argv[i + 1]) opts.height = intArg(argv[++i], 200, 10000) ?? opts.height;
  }
  return opts;
}

async function fetchHealth(host, port) {
  try {
    const res = await fetch(`http://${host}:${port}/api/health`, { signal: AbortSignal.timeout(1500) });
    if (!res.ok) return null;
    const body = await res.json();
    return body && body.ok === true ? body : null;
  } catch {
    return null;
  }
}

export function isServerCurrent(health, serverPath = SERVER) {
  if (!health || health.ok !== true) return false;
  try {
    const diskMtime = Math.round(statSync(serverPath).mtimeMs);
    return typeof health.server_mtime === 'number' && health.server_mtime === diskMtime;
  } catch {
    return true;
  }
}

const pidFile = (port) => join(STATE_DIR, `server-${port}.pid`);

function startServer({ host, port }) {
  mkdirSync(STATE_DIR, { recursive: true });
  const outFd = openSync(join(STATE_DIR, 'server.out.log'), 'a');
  const errFd = openSync(join(STATE_DIR, 'server.err.log'), 'a');
  const child = spawn(process.execPath, [SERVER, '--port', String(port), '--host', host], {
    cwd: ROOT,
    detached: true,
    windowsHide: true,
    stdio: ['ignore', outFd, errFd],
  });
  child.unref();
  closeSync(outFd);
  closeSync(errFd);
  writeFileSync(pidFile(port), String(child.pid));
  return child;
}

function findBrowser() {
  const env = process.env;
  const candidates = process.platform === 'win32'
    ? [
        join(env.ProgramFiles || '', 'Microsoft/Edge/Application/msedge.exe'),
        join(env['ProgramFiles(x86)'] || '', 'Microsoft/Edge/Application/msedge.exe'),
        join(env.ProgramFiles || '', 'Google/Chrome/Application/chrome.exe'),
        join(env['ProgramFiles(x86)'] || '', 'Google/Chrome/Application/chrome.exe'),
        join(env.LOCALAPPDATA || '', 'Google/Chrome/Application/chrome.exe'),
      ]
    : process.platform === 'darwin'
      ? [
          '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
          '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
        ]
      : ['/usr/bin/microsoft-edge', '/usr/bin/google-chrome', '/usr/bin/chromium', '/usr/bin/chromium-browser'];
  return candidates.find((p) => p && existsSync(p)) || null;
}

function openWindow(url, { width, height }) {
  const browser = findBrowser();
  if (browser) {
    spawn(browser, [`--app=${url}`, `--window-size=${width},${height}`], {
      detached: true,
      stdio: 'ignore',
    }).unref();
    return;
  }
  console.warn('Edge/Chrome not found, falling back to the default browser.');
  const [cmd, args] = process.platform === 'win32'
    ? ['cmd', ['/c', 'start', '', url]]
    : process.platform === 'darwin' ? ['open', [url]] : ['xdg-open', [url]];
  spawn(cmd, args, { detached: true, stdio: 'ignore', windowsHide: true }).unref();
}

async function stop({ port }) {
  const file = pidFile(port);
  if (!existsSync(file)) {
    console.log(`No agy-monitor server started by this launcher on port ${port}.`);
    return;
  }
  const pid = Number(readFileSync(file, 'utf8'));
  try {
    process.kill(pid);
    console.log(`agy-monitor stopped (pid ${pid}).`);
  } catch (err) {
    console.log(`Process ${pid} is not running (${err.code}).`);
  }
  rmSync(file, { force: true });
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.stop) return stop(opts);

  const url = `http://${opts.host}:${opts.port}/dashboard`;
  const health = await fetchHealth(opts.host, opts.port);
  let needStart = !health;

  if (health && (opts.restart || !isServerCurrent(health))) {
    console.log(opts.restart
      ? `Restarting agy-monitor on port ${opts.port}...`
      : `Detected updated server.mjs; restarting agy-monitor on port ${opts.port}...`);
    await stop(opts);
    let stopped = false;
    for (let i = 0; i < 20 && !stopped; i++) {
      await new Promise((r) => setTimeout(r, 150));
      stopped = !(await fetchHealth(opts.host, opts.port));
    }
    if (!stopped) {
      console.error(`Existing agy-monitor server on port ${opts.port} is outdated and could not be stopped automatically. Please stop it manually and retry.`);
      process.exit(1);
    }
    needStart = true;
  }

  if (!needStart) {
    console.log(`agy-monitor already running at ${url}`);
  } else {
    startServer(opts);
    let ok = false;
    for (let i = 0; i < 40 && !ok; i++) {
      await new Promise((r) => setTimeout(r, 250));
      ok = Boolean(await fetchHealth(opts.host, opts.port));
    }
    if (!ok) {
      console.error(`Server failed to start on port ${opts.port}. See logs in ${STATE_DIR}`);
      process.exit(1);
    }
    console.log(`agy-monitor started at ${url}`);
  }
  if (!opts.noWindow) openWindow(url, opts);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err.message);
    process.exit(1);
  });
}
