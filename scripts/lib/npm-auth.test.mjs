import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { withTemporaryNpmUserConfig } from './npm-auth.mjs';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const SENTINEL_TOKEN = 'sentinel-npm-token-not-a-secret';

test('temporary userconfig works for callback and is removed on success', async () => {
  let capturedPath = null;
  const result = await withTemporaryNpmUserConfig(SENTINEL_TOKEN, async (userconfigPath) => {
    capturedPath = userconfigPath;
    const relative = path.relative(root, userconfigPath);
    assert.ok(relative.startsWith('..') || path.isAbsolute(relative), 'config must be outside repository');
    assert.equal(path.basename(userconfigPath), '.npmrc');
    const content = fs.readFileSync(userconfigPath, 'utf8');
    assert.equal(content, `//registry.npmjs.org/:_authToken=${SENTINEL_TOKEN}\nregistry=https://registry.npmjs.org/\n`);
    if (process.platform !== 'win32') {
      assert.equal(fs.statSync(path.dirname(userconfigPath)).mode & 0o777, 0o700);
      assert.equal(fs.statSync(userconfigPath).mode & 0o777, 0o600);
    }
    return 'callback-result';
  });
  assert.equal(result, 'callback-result');
  assert.equal(fs.existsSync(path.dirname(capturedPath)), false);
});

test('temporary userconfig is removed when callback throws', async () => {
  let capturedPath = null;
  await assert.rejects(
    withTemporaryNpmUserConfig(SENTINEL_TOKEN, async (userconfigPath) => {
      capturedPath = userconfigPath;
      assert.equal(fs.existsSync(userconfigPath), true);
      throw new Error('constructed callback failure');
    }),
    { message: 'constructed callback failure' },
  );
  assert.equal(fs.existsSync(path.dirname(capturedPath)), false);
});

test('pre-existing project sentinel config is neither modified nor deleted', async () => {
  const projectDir = fs.mkdtempSync(path.join(os.tmpdir(), 'axiom-npm-sentinel-'));
  const sentinelConfig = path.join(projectDir, '.npmrc');
  const sentinelContent = '//registry.example.invalid/:_authToken=sentinel-existing-config\n';
  try {
    fs.writeFileSync(sentinelConfig, sentinelContent);
    await withTemporaryNpmUserConfig(SENTINEL_TOKEN, async (userconfigPath) => {
      assert.notEqual(userconfigPath, sentinelConfig);
      assert.equal(fs.readFileSync(userconfigPath, 'utf8').includes(SENTINEL_TOKEN), true);
    });
    assert.equal(fs.existsSync(sentinelConfig), true);
    assert.equal(fs.readFileSync(sentinelConfig, 'utf8'), sentinelContent);
  } finally {
    fs.rmSync(projectDir, { recursive: true, force: true });
  }
});
