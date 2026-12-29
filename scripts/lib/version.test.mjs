import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { bumpVersion, checkReleaseChangelog, checkVersionConsistency } from './version.mjs';

function writeFixture(root) {
  const files = {
    'Cargo.toml': `[workspace]
members = ["crates/axiom-core"]

[workspace.package]
version = "1.0.0"
license = "Apache-2.0"

[workspace.dependencies]
axiom-core = { path = "crates/axiom-core", package = "axiom-agent-core", version = "1.0.0" }
axiom-providers = { path = "crates/axiom-providers", package = "axiom-agent-providers", version = "1.0.0" }
axiom-runtime = { path = "crates/axiom-runtime", package = "axiom-agent-runtime", version = "1.0.0" }
serde = { version = "1", features = ["derive"] }
`,
    'Cargo.lock': `version = 4

[[package]]
name = "axiom-agent-capi"
version = "1.0.0"

[[package]]
name = "axiom-agent-core"
version = "1.0.0"

[[package]]
name = "axiom-agent-providers"
version = "1.0.0"

[[package]]
name = "axiom-agent-runtime"
version = "1.0.0"

[[package]]
name = "axiom-agent-tauri"
version = "1.0.0"

[[package]]
name = "axiom-napi"
version = "1.0.0"
`,
    'bindings/axiom-napi/package.json': `{
  "name": "@axiom-native/agent",
  "version": "1.0.0",
  "dependencies": {
    "demo": "1.0.0"
  }
}
`,
    'bindings/axiom-napi/package-lock.json': `{
  "name": "@axiom-native/agent",
  "version": "1.0.0",
  "lockfileVersion": 3,
  "packages": {
    "": {
      "name": "@axiom-native/agent",
      "version": "1.0.0"
    }
  }
}
`,
    'examples/electron/package-lock.json': `{
  "name": "axiom-electron-example",
  "version": "1.0.0",
  "packages": {
    "../../bindings/axiom-napi": {
      "name": "@axiom-native/agent",
      "version": "1.0.0"
    }
  }
}
`,
    'bindings/axiom-python/pyproject.toml': `[build-system]
requires = ["setuptools>=75"]

[project]
name = "axiom-native"
version = "1.0.0"
dependencies = []
`,
    'bindings/axiom-python/src/axiom_agent/__init__.py': `"""Demo."""

__version__ = "1.0.0"
`,
    'CHANGELOG.md': `# Changelog

## [Unreleased]

### Added

- Demo change.
`,
  };
  for (const [relative, content] of Object.entries(files)) {
    const full = path.join(root, relative);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(full, content);
  }
}

function fixtureRoot() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'axiom-version-'));
  writeFixture(root);
  return root;
}

test('consistent fixture passes version check', () => {
  const root = fixtureRoot();
  try {
    const result = checkVersionConsistency(root);
    assert.equal(result.version, '1.0.0');
    assert.deepEqual(result.errors, []);
    assert.ok(result.files.length >= 7);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('bump updates every mirror without touching unrelated versions', () => {
  const root = fixtureRoot();
  try {
    const result = bumpVersion(root, '1.0.2');
    assert.equal(result.oldVersion, '1.0.0');
    assert.equal(result.version, '1.0.2');
    const check = checkVersionConsistency(root);
    assert.equal(check.version, '1.0.2');
    assert.deepEqual(check.errors, []);

    const cargo = fs.readFileSync(path.join(root, 'Cargo.toml'), 'utf8');
    assert.match(cargo, /\[workspace\.package\]\nversion = "1\.0\.2"/);
    assert.match(cargo, /axiom-core = .*version = "1\.0\.2"/);
    assert.match(cargo, /axiom-providers = .*version = "1\.0\.2"/);
    assert.match(cargo, /axiom-runtime = .*version = "1\.0\.2"/);
    assert.match(cargo, /serde = \{ version = "1",/);

    const lock = fs.readFileSync(path.join(root, 'Cargo.lock'), 'utf8');
    assert.doesNotMatch(lock, /(?:axiom-agent-|axiom-napi)[\s\S]*?version = "1\.0\.0"/);

    const npm = JSON.parse(fs.readFileSync(path.join(root, 'bindings/axiom-napi/package.json'), 'utf8'));
    assert.equal(npm.version, '1.0.2');
    assert.equal(npm.dependencies.demo, '1.0.0');

    const npmLock = JSON.parse(fs.readFileSync(path.join(root, 'bindings/axiom-napi/package-lock.json'), 'utf8'));
    assert.equal(npmLock.version, '1.0.2');
    assert.equal(npmLock.packages[''].version, '1.0.2');

    const exampleLock = JSON.parse(
      fs.readFileSync(path.join(root, 'examples/electron/package-lock.json'), 'utf8'),
    );
    assert.equal(exampleLock.version, '1.0.0');
    assert.equal(exampleLock.packages['../../bindings/axiom-napi'].version, '1.0.2');

    const pyproject = fs.readFileSync(path.join(root, 'bindings/axiom-python/pyproject.toml'), 'utf8');
    assert.match(pyproject, /version = "1\.0\.2"/);
    const init = fs.readFileSync(path.join(root, 'bindings/axiom-python/src/axiom_agent/__init__.py'), 'utf8');
    assert.match(init, /__version__ = "1\.0\.2"/);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('check reports a drifted language manifest', () => {
  const root = fixtureRoot();
  try {
    const file = path.join(root, 'bindings/axiom-python/pyproject.toml');
    fs.writeFileSync(file, fs.readFileSync(file, 'utf8').replace('"1.0.0"', '"9.9.9"'));
    const result = checkVersionConsistency(root);
    assert.equal(result.version, '1.0.0');
    assert.ok(result.errors.some((error) => error.includes('bindings/axiom-python/pyproject.toml')));
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('bump rejects invalid semver before writing', () => {
  const root = fixtureRoot();
  try {
    assert.throws(() => bumpVersion(root, 'v1.0.2'), /invalid semver/);
    assert.equal(checkVersionConsistency(root).version, '1.0.0');
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('release changelog check requires the exact version heading', () => {
  const root = fixtureRoot();
  try {
    assert.match(checkReleaseChangelog(root).error, /missing "## \[1\.0\.0\]" heading/);
    const changelogPath = path.join(root, 'CHANGELOG.md');
    fs.writeFileSync(
      changelogPath,
      fs.readFileSync(changelogPath, 'utf8').replace('## [Unreleased]', '## [1.0.0] - 2026-12-29'),
    );
    assert.equal(checkReleaseChangelog(root).error, null);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});
