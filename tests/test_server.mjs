import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { NONE, PREF_SOURCES, normalizeRange, sanitizePrefs, startServer } from '../app/node/server.mjs';
import { isServerCurrent } from '../scripts/launch.mjs';

test('PREF_SOURCES defaults to ide first and excludes t3', () => {
  assert.equal(PREF_SOURCES[0], 'ide');
  assert.equal(PREF_SOURCES.includes('t3'), false);
});

test('normalizeRange validates presets and custom hours', () => {
  assert.equal(normalizeRange('today'), 'today');
  assert.equal(normalizeRange('24h'), '24h');
  assert.equal(normalizeRange('48h'), '48h');
  assert.equal(normalizeRange('8760h'), '8760h');
  assert.equal(normalizeRange('0h'), null);
  assert.equal(normalizeRange('8761h'), null);
  assert.equal(normalizeRange('abc'), null);
});

test('sanitizePrefs filters invalid fields and preserves explicit empty lists', () => {
  const cleaned = sanitizePrefs({
    models: ['gemini-4-hydrogen-high', 123],
    sessions: 'none',
    range: '7d',
    interval: 5,
    theme: 'dark',
    source: 'acp',
    subagents: 'merge',
    maskTitles: true,
    collapsed: { main: true, bogus: true, model: 'yes' },
    order: [],
    kpis: ['total', 'thinking', 'invalid', 'total'],
  });
  assert.deepEqual(cleaned, {
    models: ['gemini-4-hydrogen-high'],
    sessions: 'none',
    range: '7d',
    interval: 5,
    theme: 'dark',
    source: 'acp',
    subagents: 'merge',
    maskTitles: true,
    collapsed: { main: true },
    order: [],
    kpis: ['total', 'thinking'],
  });
  assert.deepEqual(sanitizePrefs({ maskTitles: 'yes', source: 't3' }), {});
});

test('server endpoints: health, prefs persistence, dashboard placeholder injection, and /api/data', async () => {
  const tmpDir = await mkdtemp(join(os.tmpdir(), 'agy-monitor-test-'));
  const clientDir = join(tmpDir, 'client');
  const prefsPath = join(tmpDir, 'prefs.json');

  // 创建最小测试用 client 文件用于验证占位符注入
  await import('node:fs/promises').then((fs) => fs.mkdir(clientDir, { recursive: true }));
  await writeFile(
    join(clientDir, 'index.html'),
    '<html><script>const V="__VERSION__",C=__CARD_IDS__,K=__KPI_KEYS__;</script></html>',
    'utf8',
  );
  await writeFile(join(clientDir, 'echarts.min.js'), '/* mock echarts */', 'utf8');

  const srv = await startServer({
    port: 0,
    clientRoot: clientDir,
    prefsPath,
  });

  try {
    // 1) /api/health
    const hRes = await fetch(`${srv.baseUrl}/api/health`);
    assert.equal(hRes.status, 200);
    const hJson = await hRes.json();
    assert.equal(hJson.ok, true);
    assert.equal(typeof hJson.version, 'string');
    assert.deepEqual(hJson.sources, PREF_SOURCES);
    assert.equal(typeof hJson.server_mtime, 'number');
    assert.equal(isServerCurrent(hJson), true);
    assert.equal(isServerCurrent({ ok: true, version: '0.1.0' }), false);
    assert.equal(isServerCurrent({ ok: true, server_mtime: hJson.server_mtime - 1000 }), false);

    // 2) / redirect -> /dashboard
    const rRes = await fetch(`${srv.baseUrl}/`, { redirect: 'manual' });
    assert.equal(rRes.status, 302);
    assert.equal(rRes.headers.get('location'), '/dashboard');

    // 3) /dashboard placeholder injection
    const dRes = await fetch(`${srv.baseUrl}/dashboard`);
    assert.equal(dRes.status, 200);
    const dText = await dRes.text();
    assert.match(dText, /"0\.1\.1"/);
    assert.match(dText, /"main"/);
    assert.match(dText, /"thinking"/);

    // 4) /echarts.min.js
    const eRes = await fetch(`${srv.baseUrl}/echarts.min.js`);
    assert.equal(eRes.status, 200);
    assert.match(await eRes.text(), /mock echarts/);

    // 5) /api/prefs GET & POST
    const pGet0 = await fetch(`${srv.baseUrl}/api/prefs`).then((r) => r.json());
    assert.deepEqual(pGet0, {});

    const pPost = await fetch(`${srv.baseUrl}/api/prefs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ range: '7d', interval: 5, theme: 'light', badField: 'drop' }),
    }).then((r) => r.json());
    assert.deepEqual(pPost, { range: '7d', interval: 5, theme: 'light' });

    const pGet1 = await fetch(`${srv.baseUrl}/api/prefs`).then((r) => r.json());
    assert.deepEqual(pGet1, { range: '7d', interval: 5, theme: 'light' });

    // 6) /api/data with real python backend & explicit empty sentinel (defaults to source=ide)
    const dataRes = await fetch(`${srv.baseUrl}/api/data?range=all&models=${NONE}`);
    assert.equal(dataRes.status, 200);
    const dataJson = await dataRes.json();
    assert.equal(dataJson.source, 'ide');
    assert.equal(dataJson.overview.calls, 0);
    assert.equal(Array.isArray(dataJson.available_models), true);

    // 7) 404
    const notFound = await fetch(`${srv.baseUrl}/unknown`);
    assert.equal(notFound.status, 404);
  } finally {
    await srv.dispose();
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test('real client index.html renders ide default as Antigravity, excludes t3, and has title mask button', async () => {
  const tmpDir = await mkdtemp(join(os.tmpdir(), 'agy-monitor-realclient-'));
  const srv = await startServer({
    port: 0,
    prefsPath: join(tmpDir, 'prefs.json'),
  });
  try {
    const res = await fetch(`${srv.baseUrl}/dashboard`);
    assert.equal(res.status, 200);
    const html = await res.text();
    assert.match(html, /<option value="ide" selected>Antigravity<\/option>/);
    assert.doesNotMatch(html, /value="t3"/);
    assert.match(html, /id="maskBtn"/);
    assert.match(html, /mask-titles/);
  } finally {
    await srv.dispose();
    await rm(tmpDir, { recursive: true, force: true });
  }
});
