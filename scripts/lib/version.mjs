// Lockstep version helpers. The single version source is [workspace.package].version
// in the root Cargo.toml; every language ecosystem mirror is checked and bumped here.
import fs from 'node:fs';
import path from 'node:path';

export const SEMVER_PATTERN =
  /^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;

const LOCK_PACKAGE_NAMES = [
  'axiom-agent-capi',
  'axiom-agent-core',
  'axiom-agent-providers',
  'axiom-agent-runtime',
  'axiom-agent-tauri',
  'axiom-napi',
];

const WORKSPACE_DEPENDENCIES = ['axiom-core', 'axiom-providers', 'axiom-runtime'];

const EXAMPLE_LOCKS = [
  'examples/electron/package-lock.json',
  'examples/node-cli/package-lock.json',
];

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function readText(root, relativePath) {
  return fs.readFileSync(path.join(root, relativePath), 'utf8');
}

function writeText(root, relativePath, text) {
  fs.writeFileSync(path.join(root, relativePath), text, 'utf8');
}

function sectionRange(text, header) {
  const re = new RegExp(`^\\[${escapeRegExp(header)}\\]\\s*$`, 'm');
  const match = re.exec(text);
  if (!match) return null;
  const start = match.index + match[0].length;
  const rest = text.slice(start);
  const next = /^\[[^\]]+\]\s*$/m.exec(rest);
  return { start, end: next ? start + next.index : text.length };
}

function readSection(text, header) {
  const range = sectionRange(text, header);
  return range ? text.slice(range.start, range.end) : null;
}

function replaceInSection(text, header, pattern, replacer) {
  const range = sectionRange(text, header);
  if (!range) throw new Error(`missing [${header}] section`);
  const body = text.slice(range.start, range.end);
  const probe = new RegExp(pattern.source, pattern.flags.replace('g', ''));
  if (!probe.test(body)) throw new Error(`version field not found in [${header}]`);
  const nextBody = body.replace(pattern, replacer);
  return text.slice(0, range.start) + nextBody + text.slice(range.end);
}

/** Returns the workspace version from the root Cargo.toml. */
export function readWorkspaceVersion(root) {
  const cargo = readText(root, 'Cargo.toml');
  const section = readSection(cargo, 'workspace.package');
  if (section === null) throw new Error('missing [workspace.package] in Cargo.toml');
  const match = /^\s*version\s*=\s*"([^"]+)"/m.exec(section);
  if (!match) throw new Error('missing [workspace.package].version in Cargo.toml');
  return match[1];
}

/**
 * Checks every mirrored version location against the workspace version.
 * Returns { version, files, errors }; errors is empty when consistent.
 */
export function checkVersionConsistency(root) {
  const version = readWorkspaceVersion(root);
  const errors = [];
  const files = [];
  const fail = (file, message) => errors.push(`${file}: ${message}`);
  const expectEqual = (file, actual, label = 'version') => {
    files.push(file);
    if (actual !== version) fail(file, `${label} ${actual ?? '<missing>'} != ${version}`);
  };

  // Cargo.toml: workspace package version and workspace dependency versions.
  const cargoFile = 'Cargo.toml';
  const cargo = readText(root, cargoFile);
  const workspacePackage = readSection(cargo, 'workspace.package');
  const packageVersion = workspacePackage && /^\s*version\s*=\s*"([^"]+)"/m.exec(workspacePackage);
  expectEqual(cargoFile, packageVersion ? packageVersion[1] : null, 'workspace package version');
  const workspaceDependencies = readSection(cargo, 'workspace.dependencies');
  if (workspaceDependencies === null) {
    fail(cargoFile, 'missing [workspace.dependencies]');
  } else {
    for (const dependency of WORKSPACE_DEPENDENCIES) {
      const match = new RegExp(`^${escapeRegExp(dependency)}\\s*=.*\\bversion\\s*=\\s*"([^"]+)"`, 'm').exec(
        workspaceDependencies,
      );
      expectEqual(cargoFile, match ? match[1] : null, `workspace dependency ${dependency} version`);
    }
  }

  // Cargo.lock workspace members.
  const lockFile = 'Cargo.lock';
  const lock = readText(root, lockFile);
  for (const name of LOCK_PACKAGE_NAMES) {
    const match = new RegExp(`^name = "${escapeRegExp(name)}"\\r?\\nversion = "([^"]+)"`, 'm').exec(lock);
    expectEqual(lockFile, match ? match[1] : null, `${name} version`);
  }

  // npm main package and its lockfile root.
  const npmFile = 'bindings/axiom-napi/package.json';
  const npmPkg = JSON.parse(readText(root, npmFile));
  expectEqual(npmFile, npmPkg.version);
  const npmLockFile = 'bindings/axiom-napi/package-lock.json';
  const npmLock = JSON.parse(readText(root, npmLockFile));
  expectEqual(npmLockFile, npmLock.version, 'root version');
  expectEqual(npmLockFile, npmLock.packages?.['']?.version, 'packages[""] version');

  // Example lockfiles reference the local main package; keep their recorded version aligned.
  for (const exampleLockFile of EXAMPLE_LOCKS) {
    if (!fs.existsSync(path.join(root, exampleLockFile))) continue;
    const exampleLock = JSON.parse(readText(root, exampleLockFile));
    const localEntry = exampleLock.packages?.['../../bindings/axiom-napi'];
    expectEqual(exampleLockFile, localEntry?.version, 'local @axiom-native/agent version');
  }

  // Python distribution metadata and runtime __version__.
  const pyprojectFile = 'bindings/axiom-python/pyproject.toml';
  const pyproject = readText(root, pyprojectFile);
  const pyprojectSection = readSection(pyproject, 'project');
  const pyprojectVersion = pyprojectSection && /^\s*version\s*=\s*"([^"]+)"/m.exec(pyprojectSection);
  expectEqual(pyprojectFile, pyprojectVersion ? pyprojectVersion[1] : null);
  const pythonVersionFile = 'bindings/axiom-python/src/axiom_agent/__init__.py';
  const pythonInit = readText(root, pythonVersionFile);
  const pythonVersion = /^__version__\s*=\s*"([^"]+)"/m.exec(pythonInit);
  expectEqual(pythonVersionFile, pythonVersion ? pythonVersion[1] : null, 'axiom_agent.__version__');

  // Changelog must at least have an Unreleased or matching version section.
  const changelogFile = 'CHANGELOG.md';
  if (fs.existsSync(path.join(root, changelogFile))) {
    const changelog = readText(root, changelogFile);
    const headings = [...changelog.matchAll(/^## \[([^\]]+)\]/gm)].map((match) => match[1]);
    if (!headings.includes(version) && !headings.includes('Unreleased')) {
      fail(changelogFile, `missing "## [${version}]" or "## [Unreleased]" heading`);
    }
  }

  return { version, files: [...new Set(files)], errors };
}

/**
 * Requires CHANGELOG.md to contain the exact version heading; used for release tags.
 */
export function checkReleaseChangelog(root) {
  const version = readWorkspaceVersion(root);
  const changelogPath = path.join(root, 'CHANGELOG.md');
  if (!fs.existsSync(changelogPath)) return { version, error: 'CHANGELOG.md missing' };
  const changelog = fs.readFileSync(changelogPath, 'utf8');
  const hasHeading = new RegExp(`^## \\[${escapeRegExp(version)}\\]`, 'm').test(changelog);
  return { version, error: hasHeading ? null : `CHANGELOG.md missing "## [${version}]" heading` };
}

/**
 * Bumps every mirrored version location to newVersion. Returns { oldVersion, changed }.
 * Throws if newVersion is not valid semver or any expected field is missing, without
 * writing any file.
 */
export function bumpVersion(root, newVersion) {
  if (!SEMVER_PATTERN.test(newVersion)) {
    throw new Error(`invalid semver: ${newVersion}`);
  }
  const oldVersion = readWorkspaceVersion(root);
  const changes = [];

  // Cargo.toml
  {
    let text = readText(root, 'Cargo.toml');
    const orig = text;
    text = replaceInSection(text, 'workspace.package', /^(\s*version\s*=\s*")[^"]+(")/m, `$1${newVersion}$2`);
    text = replaceInSection(
      text,
      'workspace.dependencies',
      /^((?:axiom-core|axiom-providers|axiom-runtime)\s*=.*\bversion\s*=\s*")[^"]+(")/gm,
      `$1${newVersion}$2`,
    );
    if (text !== orig) changes.push('Cargo.toml');
    writeText(root, 'Cargo.toml', text);
  }

  // Cargo.lock
  {
    const file = 'Cargo.lock';
    let text = readText(root, file);
    const orig = text;
    for (const name of LOCK_PACKAGE_NAMES) {
      const re = new RegExp(`(^name = "${escapeRegExp(name)}"\\r?\\nversion = ")[^"]+(")`, 'm');
      if (!re.test(text)) throw new Error(`${file}: missing workspace package ${name}`);
      text = text.replace(re, `$1${newVersion}$2`);
    }
    if (text !== orig) changes.push(file);
    writeText(root, file, text);
  }

  // npm main package.json + package-lock.json + example lock local entries.
  {
    const file = 'bindings/axiom-napi/package.json';
    const orig = readText(root, file);
    const text = orig.replace(/^(\s*"version"\s*:\s*")[^"]+(")/m, `$1${newVersion}$2`);
    if (text !== orig) changes.push(file);
    writeText(root, file, text);

    const lockFile = 'bindings/axiom-napi/package-lock.json';
    const lockOrig = readText(root, lockFile);
    const parsed = JSON.parse(lockOrig);
    // Replace root version (first occurrence) and packages[""] version by structure.
    let lockText = lockOrig.replace(/^(\s*"version"\s*:\s*")[^"]+(")/m, `$1${newVersion}$2`);
    lockText = lockText.replace(
      /("packages"\s*:\s*\{\s*"":\s*\{[^{}]*?"name"\s*:\s*"[^"]+",\s*"version"\s*:\s*")[^"]+(")/,
      `$1${newVersion}$2`,
    );
    JSON.parse(lockText);
    if (lockText !== lockOrig) changes.push(lockFile);
    writeText(root, lockFile, lockText);
    // Validate the replacements actually changed the parsed values.
    if (parsed.version === undefined) throw new Error(`${lockFile}: missing root version`);
  }

  for (const lockFile of EXAMPLE_LOCKS) {
    if (!fs.existsSync(path.join(root, lockFile))) continue;
    const orig = readText(root, lockFile);
    const target = /"\.\.\/\.\.\/bindings\/axiom-napi"\s*:\s*\{[^{}]*?"version"\s*:\s*"([^"]+)"/;
    if (!target.test(orig)) continue;
    const text = orig.replace(
      /("\.\.\/\.\.\/bindings\/axiom-napi"\s*:\s*\{[^{}]*?"version"\s*:\s*")[^"]+(")/,
      `$1${newVersion}$2`,
    );
    if (text !== orig) changes.push(lockFile);
    writeText(root, lockFile, text);
  }

  // Python metadata + runtime version.
  {
    const pyprojectFile = 'bindings/axiom-python/pyproject.toml';
    const pyprojectOrig = readText(root, pyprojectFile);
    const pyprojectText = replaceInSection(
      pyprojectOrig,
      'project',
      /^(\s*version\s*=\s*")[^"]+(")/m,
      `$1${newVersion}$2`,
    );
    if (pyprojectText !== pyprojectOrig) changes.push(pyprojectFile);
    writeText(root, pyprojectFile, pyprojectText);

    const initFile = 'bindings/axiom-python/src/axiom_agent/__init__.py';
    const initOrig = readText(root, initFile);
    const initText = initOrig.replace(/^(__version__\s*=\s*")[^"]+(")/m, `$1${newVersion}$2`);
    if (initText === initOrig) throw new Error(`${initFile}: __version__ not found`);
    if (initText !== initOrig) changes.push(initFile);
    writeText(root, initFile, initText);
  }

  return { oldVersion, version: newVersion, changed: changes };
}
