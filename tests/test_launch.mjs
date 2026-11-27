import assert from 'node:assert/strict';
import test from 'node:test';

import { parseArgs } from '../scripts/launch.mjs';

test('parseArgs defaults', () => {
  const o = parseArgs([], {});
  assert.deepEqual(o, { port: 18790, host: '127.0.0.1', width: 560, height: 900, noWindow: false, restart: false, stop: false });
});

test('parseArgs reads flags and env, ignores invalid numbers', () => {
  const o = parseArgs(['--port', '18800', '--no-window', '--width', '480', '--height', 'abc', '--restart', '--stop'], { AGY_MONITOR_HOST: '0.0.0.0' });
  assert.equal(o.port, 18800);
  assert.equal(o.host, '0.0.0.0');
  assert.equal(o.width, 480);
  assert.equal(o.height, 900);
  assert.equal(o.noWindow, true);
  assert.equal(o.restart, true);
  assert.equal(o.stop, true);
  assert.equal(parseArgs(['--port', '99999'], {}).port, 18790);
  assert.equal(parseArgs([], { AGY_MONITOR_PORT: '19000' }).port, 19000);
});
