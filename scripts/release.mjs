// Release rehearsal: stage current-platform artifacts into dist/ and verify staged artifacts.
// This script NEVER publishes, pushes, tags, or claims registry names.
import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createZip, readZip, readTarGz, peExports, peMachine, walkFiles } from './lib/archive.mjs';
import { missingAxiomSymbols, parseAxiomHeaderExports } from './lib/abi.mjs';
import { npmCommand } from './lib/npm.mjs';
import { pythonExecutable } from './lib/python.mjs';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const distDir = path.join(root, 'dist');
const stageRoot = path.join(root, 'build/release-stage');
// REQUIRED_SYMBOLS is parsed from include/axiom/axiom.h so the ABI contract has a
// single source of truth; add or remove exports only through cbindgen output.
const REQUIRED_SYMBOLS = parseAxiomHeaderExports(
  fs.readFileSync(path.join(root, 'include/axiom/axiom.h'), 'utf8'),
);
const PYTHON_NATIVE_NAMES = {
  'win32-x64-msvc': 'axiom.dll',
  'darwin-arm64': 'libaxiom.dylib',
  'linux-x64-gnu': 'libaxiom.so.1',
};
const PYTHON_ARCHITECTURES = {
  'win32-x64-msvc': 'x64',
  'darwin-arm64': 'arm64',
  'linux-x64-gnu': 'x86_64',
};
const PYTHON_DYNAMIC_IDS = {
  'win32-x64-msvc': null,
  'darwin-arm64': '@rpath/libaxiom.dylib',
  'linux-x64-gnu': 'libaxiom.so.1',
};
const PYTHON_WHEEL_TAGS = {
  'win32-x64-msvc': 'win_amd64',
  'darwin-arm64': 'macosx_11_0_arm64',
  'linux-x64-gnu': 'manylinux_2_35_x86_64',
};
const mode = process.argv.includes('--stage') ? 'stage' : process.argv.includes('--verify') ? 'verify' : null;
if (!mode) {
  console.error('usage: node scripts/release.mjs --stage | --verify');
  process.exit(2);
}

const VERSION_CACHE = new Map();
function readWorkspaceVersion() {
  if (VERSION_CACHE.has('version')) return VERSION_CACHE.get('version');
  const cargo = fs.readFileSync(path.join(root, 'Cargo.toml'), 'utf8');
  const m = /\[workspace\.package\][\s\S]*?\bversion\s*=\s*"([^"]+)"/.exec(cargo);
  if (!m) throw new Error('workspace version not found in Cargo.toml');
  VERSION_CACHE.set('version', m[1]);
  return m[1];
}

function platformInfo() {
  if (process.platform === 'win32' && process.arch === 'x64') {
    return { suffix: 'win32-x64-msvc', sdkName: 'win-x64-msvc', archive: 'zip' };
  }
  if (process.platform === 'darwin' && process.arch === 'arm64') return { suffix: 'darwin-arm64', sdkName: 'macos-universal', archive: 'tar.gz' };

  if (process.platform === 'linux' && process.arch === 'x64') return { suffix: 'linux-x64-gnu', sdkName: 'linux-x64-gnu', archive: 'tar.gz' };
  throw new Error(`unsupported release platform ${process.platform}-${process.arch}`);
}

function run(cmd, args, opts = {}) {
  // npm routes through the node binary + npm-cli.js (see lib/npm.mjs): bare
  // 'npm' is not spawnable shell-less on GitHub Windows runners.
  if (cmd === 'npm') {
    const { cmd: exe, args: prefix } = npmCommand();
    execFileSync(exe, [...prefix, ...args], { cwd: root, stdio: 'inherit', ...opts });
    return;
  }
  execFileSync(cmd, args, { cwd: root, stdio: 'inherit', ...opts });
}

function sha256(file) {
  return crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex');
}

function readNamesJson() {
  return JSON.parse(fs.readFileSync(path.join(root, 'release/names.json'), 'utf8'));
}

function headerExports() {
  const text = fs.readFileSync(path.join(root, 'include/axiom/axiom.h'), 'utf8');
  const names = new Set();
  for (const match of text.matchAll(/AXIOM_API\s+[^;]*?\b(axiom_[a-z0-9_]+)\s*\(/g)) {
    names.add(match[1]);
  }
  return names;
}

function pythonWheelPrefix(names) {
  return names.python.distribution.replace(/[-_.]+/g, '_');
}

function wheelFileName(names, version, wheelTag) {
  return `${pythonWheelPrefix(names)}-${version}-py3-none-${wheelTag}.whl`;
}

function parseWheelHeaders(text) {
  const headers = new Map();
  for (const line of text.split(/\r?\n/)) {
    if (line === '') break;
    const colon = line.indexOf(':');
    if (colon <= 0) continue;
    const key = line.slice(0, colon).trim().toLowerCase();
    const value = line.slice(colon + 1).trim();
    if (!headers.has(key)) headers.set(key, []);
    headers.get(key).push(value);
  }
  return headers;
}

function firstHeader(headers, key) {
  const values = headers.get(key);
  return values && values.length > 0 ? values[0] : '';
}

function splitCsvLine(line) {
  const fields = [];
  let current = '';
  let quoted = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (quoted) {
      if (ch === '"' && line[i + 1] === '"') {
        current += '"';
        i += 1;
      } else if (ch === '"') {
        quoted = false;
      } else {
        current += ch;
      }
    } else if (ch === '"') {
      quoted = true;
    } else if (ch === ',') {
      fields.push(current);
      current = '';
    } else {
      current += ch;
    }
  }
  fields.push(current);
  return fields;
}

function withTempNative(name, data, fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'axiom-wheel-native-'));
  const file = path.join(dir, name);
  try {
    fs.writeFileSync(file, data);
    return fn(file);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function pythonNativeVersion(nativeFile, expectedVersion) {
  const out = runCapture(pythonExecutable(), [
    '-c',
    'import ctypes, sys\nlib = ctypes.CDLL(sys.argv[1])\nlib.axiom_version.restype = ctypes.c_char_p\nprint(lib.axiom_version().decode("utf-8"))',
    nativeFile,
  ]);
  const actual = out.trim();
  if (actual !== expectedVersion) {
    throw new Error(`native axiom_version() ${actual} != workspace version ${expectedVersion}`);
  }
  return actual;
}

function verifyWheelNative(wheelPath, version, platformSuffix, wheelTag) {
  const base = path.basename(wheelPath);
  const entries = readZip(fs.readFileSync(wheelPath));
  const nativeName = PYTHON_NATIVE_NAMES[platformSuffix];
  const nativeKey = `axiom_agent/_lib/${nativeName}`;
  const nativeBuf = entries.get(nativeKey);
  if (!nativeBuf) throw new Error(`${base}: wheel missing ${nativeKey}`);
  if (platformSuffix === 'win32-x64-msvc') {
    const machine = peMachine(nativeBuf);
    if (machine !== 0x8664) throw new Error(`${base}: axiom.dll PE machine ${machine.toString(16)} is not x64`);
    const exports = new Set(peExports(nativeBuf));
    const missing = REQUIRED_SYMBOLS.filter((sym) => !exports.has(sym));
    if (missing.length > 0) throw new Error(`${base}: axiom.dll missing exports: ${missing.join(', ')}`);
    const nativeVersion = withTempNative(nativeName, nativeBuf, (file) => pythonNativeVersion(file, version));
    return {
      architecture: PYTHON_ARCHITECTURES[platformSuffix],
      symbolsComplete: true,
      dynamicId: PYTHON_DYNAMIC_IDS[platformSuffix],
      nativeVersion,
    };
  }
  if (platformSuffix === 'linux-x64-gnu') {
    const symbols = withTempNative(nativeName, nativeBuf, (file) =>
      parseNmSymbols(runCapture('nm', ['-D', '--defined-only', file])));
    const missing = REQUIRED_SYMBOLS.filter((sym) => !symbols.has(sym));
    if (missing.length > 0) throw new Error(`${base}: libaxiom.so missing exports: ${missing.join(', ')}`);
    const dynamic = withTempNative(nativeName, nativeBuf, (file) => runCapture('readelf', ['-d', file]));
    if (!/\(SONAME\).*\[libaxiom\.so\.1\]/.test(dynamic)) {
      throw new Error(`${base}: libaxiom.so.1 SONAME not found by readelf`);
    }
    const audit = runCapture(pythonExecutable(), ['-m', 'auditwheel', 'show', wheelPath]);
    if (!audit.includes(wheelTag)) {
      throw new Error(`${base}: auditwheel show did not confirm ${wheelTag}`);
    }
    const nativeVersion = withTempNative(nativeName, nativeBuf, (file) => pythonNativeVersion(file, version));
    return {
      architecture: PYTHON_ARCHITECTURES[platformSuffix],
      symbolsComplete: true,
      dynamicId: PYTHON_DYNAMIC_IDS[platformSuffix],
      nativeVersion,
      auditwheel: wheelTag,
    };
  }
  if (platformSuffix === 'darwin-arm64') {
    const symbols = withTempNative(nativeName, nativeBuf, (file) =>
      parseNmSymbols(runCapture('nm', ['-gU', file])));
    const missing = REQUIRED_SYMBOLS.filter((sym) => !symbols.has(sym));
    if (missing.length > 0) throw new Error(`${base}: libaxiom.dylib missing exports: ${missing.join(', ')}`);
    const dynamic = withTempNative(nativeName, nativeBuf, (file) => runCapture('otool', ['-D', file]));
    if (!dynamic.includes('@rpath/libaxiom.dylib')) {
      throw new Error(`${base}: @rpath/libaxiom.dylib install name not found by otool -D`);
    }
    const lipo = withTempNative(nativeName, nativeBuf, (file) => runCapture('lipo', ['-info', file]));
    if (!/\barm64\b/.test(lipo)) throw new Error(`${base}: lipo -info did not confirm arm64`);
    const build = withTempNative(nativeName, nativeBuf, (file) => runCapture('vtool', ['-show-build', file]));
    const minos = /\bminos\s+([0-9.]+)/.exec(build);
    if (!minos || minos[1] !== '11.0') {
      throw new Error(`${base}: vtool minos ${minos ? minos[1] : '<missing>'} != 11.0`);
    }
    const nativeVersion = withTempNative(nativeName, nativeBuf, (file) => pythonNativeVersion(file, version));
    return {
      architecture: PYTHON_ARCHITECTURES[platformSuffix],
      symbolsComplete: true,
      dynamicId: PYTHON_DYNAMIC_IDS[platformSuffix],
      nativeVersion,
      minos: minos[1],
    };
  }
  throw new Error(`unsupported Python wheel platform ${platformSuffix}`);
}

function validatePythonWheel(wheelPath, version, platformSuffix, names, record) {
  const base = path.basename(wheelPath);
  const errors = [];
  const wheelTag = names.python.wheelTags[platformSuffix];
  const expectedName = wheelFileName(names, version, wheelTag);
  if (!wheelTag) return [`${base}: unknown platform ${platformSuffix}`];
  if (base !== expectedName) errors.push(`${base}: expected wheel name ${expectedName}`);
  if (!fs.existsSync(wheelPath)) return [...errors, `${base}: wheel file missing`];

  if (record) {
    if (record.wheelTag !== wheelTag) errors.push(`${base}: staging wheelTag ${record.wheelTag} != ${wheelTag}`);
    if (record.symbolsComplete !== true) errors.push(`${base}: staging symbolsComplete is not true`);
    if (record.architecture !== PYTHON_ARCHITECTURES[platformSuffix]) {
      errors.push(`${base}: staging architecture ${record.architecture} != ${PYTHON_ARCHITECTURES[platformSuffix]}`);
    }
    if (record.dynamicId !== PYTHON_DYNAMIC_IDS[platformSuffix]) {
      errors.push(`${base}: staging dynamicId ${record.dynamicId} != ${PYTHON_DYNAMIC_IDS[platformSuffix]}`);
    }
    if (record.nativeVersion !== version) {
      errors.push(`${base}: staging nativeVersion ${record.nativeVersion} != ${version}`);
    }
    if (record.sha256 !== sha256(wheelPath)) {
      errors.push(`${base}: wheel sha256 ${sha256(wheelPath)} != staging ${record.sha256}`);
    }
    if (platformSuffix === 'linux-x64-gnu' && record.auditwheel !== wheelTag) {
      errors.push(`${base}: staging auditwheel ${record.auditwheel} != ${wheelTag}`);
    }
    if (platformSuffix === 'darwin-arm64' && record.minos !== '11.0') {
      errors.push(`${base}: staging minos ${record.minos} != 11.0`);
    }
  }

  let entries;
  try {
    entries = readZip(fs.readFileSync(wheelPath));
  } catch (err) {
    return [...errors, `${base}: unreadable wheel: ${err.message}`];
  }
  const files = [...entries.keys()].filter((name) => !name.endsWith('/'));
  const nativeKey = `axiom_agent/_lib/${PYTHON_NATIVE_NAMES[platformSuffix]}`;
  const distInfo = `${pythonWheelPrefix(names)}-${version}.dist-info`;
  for (const required of [`axiom_agent/__init__.py`, 'axiom_agent/_native.py', 'axiom_agent/py.typed', nativeKey]) {
    if (!entries.has(required)) errors.push(`${base}: missing ${required}`);
  }
  const licenseEntries = files.filter((file) => /(^|\/)LICENSE$/.test(file));
  if (licenseEntries.length === 0) errors.push(`${base}: missing LICENSE`);
  const rootLicense = fs.readFileSync(path.join(root, 'LICENSE')).toString('utf8').replace(/\r\n/g, '\n');
  for (const license of licenseEntries) {
    const entryLicense = entries.get(license).toString('utf8').replace(/\r\n/g, '\n');
    if (entryLicense !== rootLicense) errors.push(`${base}: ${license} differs from root LICENSE`);
  }
  for (const file of files) {
    if (file.split('/').includes('..') || file.startsWith('/')) {
      errors.push(`${base}: unsafe wheel entry ${file}`);
      continue;
    }
    if (file.startsWith('axiom_agent/')) {
      const rel = file.slice('axiom_agent/'.length);
      if (rel === 'py.typed') continue;
      if (rel.startsWith('_lib/')) {
        if (rel !== `_lib/${PYTHON_NATIVE_NAMES[platformSuffix]}`) {
          errors.push(`${base}: unexpected binary ${file}`);
        }
        continue;
      }
      if (/^[A-Za-z0-9_]+(?:\/[A-Za-z0-9_]+)*\.py$/.test(rel)
        && !rel.split('/').some((part) => part === 'tests' || part === 'test' || part === '__pycache__')) {
        continue;
      }
      errors.push(`${base}: unexpected file in wheel: ${file}`);
      continue;
    }
    if (file === `${distInfo}/METADATA` || file === `${distInfo}/WHEEL` || file === `${distInfo}/RECORD`
      || file === `${distInfo}/top_level.txt` || file === `${distInfo}/LICENSE`
      || file === `${distInfo}/licenses/LICENSE`) {
      continue;
    }
    errors.push(`${base}: unexpected top-level wheel entry: ${file}`);
  }
  const binaries = files.filter((file) => /\.(?:dll|dylib|so(?:\.\d+)*)$/i.test(file));
  if (binaries.length !== 1 || binaries[0] !== nativeKey) {
    errors.push(`${base}: wheel must contain exactly one native library ${nativeKey}, found: ${binaries.join(', ') || '<none>'}`);
  }

  const metadataBuf = entries.get(`${distInfo}/METADATA`);
  if (!metadataBuf) errors.push(`${base}: missing ${distInfo}/METADATA`);
  else {
    const metadata = parseWheelHeaders(metadataBuf.toString('utf8'));
    if (firstHeader(metadata, 'name') !== names.python.distribution) errors.push(`${base}: METADATA Name ${firstHeader(metadata, 'name')} != ${names.python.distribution}`);
    if (firstHeader(metadata, 'version') !== version) {
      errors.push(`${base}: METADATA Version ${firstHeader(metadata, 'version')} != ${version}`);
    }
    if (firstHeader(metadata, 'requires-python') !== '>=3.11') {
      errors.push(`${base}: METADATA Requires-Python ${firstHeader(metadata, 'requires-python')} != >=3.11`);
    }
    const runtimeDeps = (metadata.get('requires-dist') || []).filter(
      (value) => !/;\s*extra\s*==\s*"/i.test(value),
    );
    if (runtimeDeps.length > 0) errors.push(`${base}: METADATA must not declare runtime dependencies`);
  }
  const wheelBuf = entries.get(`${distInfo}/WHEEL`);
  if (!wheelBuf) errors.push(`${base}: missing ${distInfo}/WHEEL`);
  else {
    const wheel = parseWheelHeaders(wheelBuf.toString('utf8'));
    if (firstHeader(wheel, 'root-is-purelib').toLowerCase() !== 'false') {
      errors.push(`${base}: WHEEL Root-Is-Purelib != false`);
    }
    if (firstHeader(wheel, 'tag') !== `py3-none-${wheelTag}`) {
      errors.push(`${base}: WHEEL Tag ${firstHeader(wheel, 'tag')} != py3-none-${wheelTag}`);
    }
  }

  const recordBuf = entries.get(`${distInfo}/RECORD`);
  if (!recordBuf) errors.push(`${base}: missing ${distInfo}/RECORD`);
  else {
    const rows = new Map();
    for (const line of recordBuf.toString('utf8').split(/\r?\n/)) {
      if (!line) continue;
      const fields = splitCsvLine(line);
      if (fields.length !== 3) {
        errors.push(`${base}: malformed RECORD line: ${line}`);
        continue;
      }
      if (rows.has(fields[0])) errors.push(`${base}: duplicate RECORD entry ${fields[0]}`);
      rows.set(fields[0], { hash: fields[1], size: fields[2] });
    }
    const recordName = `${distInfo}/RECORD`;
    const self = rows.get(recordName);
    if (!self) errors.push(`${base}: RECORD missing itself`);
    else if (self.hash !== '' || self.size !== '') errors.push(`${base}: RECORD self entry must have empty hash and size`);
    for (const file of files) {
      const row = rows.get(file);
      if (!row) {
        errors.push(`${base}: RECORD missing entry ${file}`);
        continue;
      }
      if (file === recordName) continue;
      const data = entries.get(file);
      const hash = `sha256=${crypto.createHash('sha256').update(data).digest('base64url')}`;
      if (row.hash !== hash) errors.push(`${base}: RECORD hash mismatch for ${file}`);
      if (row.size !== String(data.length)) errors.push(`${base}: RECORD size mismatch for ${file}`);
    }
    for (const rowPath of rows.keys()) {
      if (!entries.has(rowPath)) errors.push(`${base}: RECORD lists missing entry ${rowPath}`);
    }
  }
  return errors;
}

function buildPythonWheel(version, platform, names) {
  run(pythonExecutable(), ['bindings/axiom-python/scripts/build_wheel.py']);
  const wheelTag = names.python.wheelTags[platform.suffix];
  const wheelName = wheelFileName(names, version, wheelTag);
  const src = path.join(root, 'bindings/axiom-python/dist', wheelName);
  if (!fs.existsSync(src)) throw new Error(`Python wheel was not built: ${src}`);
  const dest = path.join(distDir, wheelName);
  fs.copyFileSync(src, dest);
  const native = verifyWheelNative(dest, version, platform.suffix, wheelTag);
  const record = {
    sha256: sha256(dest),
    wheelTag,
    architecture: native.architecture,
    symbolsComplete: true,
    dynamicId: native.dynamicId,
    nativeVersion: native.nativeVersion,
    ...(native.auditwheel ? { auditwheel: native.auditwheel } : {}),
    ...(native.minos ? { minos: native.minos } : {}),
  };
  const errors = validatePythonWheel(dest, version, platform.suffix, names, record);
  if (errors.length > 0) throw new Error(errors.join('; '));
  return { wheelName, record };
}

function parseNmSymbols(output) {
  const symbols = new Set();
  for (const rawLine of output.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    const parts = line.split(/\s+/);
    const symbol = parts[parts.length - 1].replace(/@.*$/, '').replace(/^_/, '');
    if (symbol) symbols.add(symbol);
  }
  return symbols;
}

function verifyNativeArtifacts(sdkTree, platform) {
  const version = readWorkspaceVersion();
  if (platform.suffix === 'win32-x64-msvc') {
    const dll = path.join(sdkTree, 'bin', 'axiom.dll');
    const exports = new Set(peExports(fs.readFileSync(dll)));
    const missing = missingAxiomSymbols(REQUIRED_SYMBOLS, exports);
    if (missing.length > 0) throw new Error(`axiom.dll missing exports: ${missing.join(', ')}`);
    return { tool: 'peExports', symbolsComplete: true, dynamicId: null };
  }
  if (platform.suffix.startsWith('linux')) {
    const real = path.join(sdkTree, 'lib', `libaxiom.so.${version}`);
    const symbols = parseNmSymbols(runCapture('nm', ['-D', '--defined-only', real]));
    const missing = missingAxiomSymbols(REQUIRED_SYMBOLS, symbols);
    if (missing.length > 0) throw new Error(`libaxiom.so missing exports: ${missing.join(', ')}`);
    const dynamic = runCapture('readelf', ['-d', real]);
    if (!/\(SONAME\).*\[libaxiom\.so\.1\]/.test(dynamic)) {
      throw new Error('libaxiom.so.1 SONAME not found by readelf');
    }
    return { tool: 'nm/readelf', symbolsComplete: true, dynamicId: 'libaxiom.so.1' };
  }
  if (platform.suffix.startsWith('darwin')) {
    const dylib = path.join(sdkTree, 'lib', 'libaxiom.dylib');
    const symbols = parseNmSymbols(runCapture('nm', ['-gU', dylib]));
    const missing = missingAxiomSymbols(REQUIRED_SYMBOLS, symbols);
    if (missing.length > 0) throw new Error(`libaxiom.dylib missing exports: ${missing.join(', ')}`);
    const dynamic = runCapture('otool', ['-D', dylib]);
    if (!dynamic.includes('@rpath/libaxiom.dylib')) {
      throw new Error('@rpath/libaxiom.dylib install name not found by otool -D');
    }
    return { tool: 'nm/otool', symbolsComplete: true, dynamicId: '@rpath/libaxiom.dylib' };
  }
  throw new Error(`unsupported platform for native verification: ${platform.suffix}`);
}

function runCapture(cmd, args) {
  return execFileSync(cmd, args, { cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}

function copyTree(src, dst, skip = new Set()) {
  fs.mkdirSync(dst, { recursive: true });
  for (const entry of fs.readdirSync(src, { withFileTypes: true })) {
    if (skip.has(entry.name)) continue;
    const from = path.join(src, entry.name);
    const to = path.join(dst, entry.name);
    if (entry.isDirectory()) copyTree(from, to, skip);
    else if (entry.isSymbolicLink()) fs.symlinkSync(fs.readlinkSync(from), to);
    else if (entry.isFile()) fs.copyFileSync(from, to);
  }
}

function checkVersionConsistency(version) {
  const names = readNamesJson();
  const pkg = JSON.parse(fs.readFileSync(path.join(root, 'bindings/axiom-napi/package.json'), 'utf8'));
  if (pkg.version !== version) throw new Error(`npm main version ${pkg.version} != ${version}`);
  if (pkg.name !== names.npm.main) throw new Error(`npm main name ${pkg.name} != names.json ${names.npm.main}`);
  // optionalDependencies are assembled by pack:platform for the publishable main package and
  // are validated inside the packed tarball by --verify.
  const crates = {
    core: 'axiom-agent-core',
    providers: 'axiom-agent-providers',
    runtime: 'axiom-agent-runtime',
    capi: 'axiom-agent-capi',
    tauri: 'axiom-agent-tauri',
  };
  for (const [dir, name] of Object.entries(crates)) {
    const toml = fs.readFileSync(path.join(root, 'crates', `axiom-${dir}`, 'Cargo.toml'), 'utf8');
    if (!toml.includes(`name = "${name}"`)) throw new Error(`crate name mismatch in axiom-${dir}`);
    if (!toml.includes('version.workspace = true')) throw new Error(`crate axiom-${dir} must inherit workspace version`);
  }
  const pythonMeta = names.python;
  if (!pythonMeta || pythonMeta.distribution !== 'axiom-native' || pythonMeta.import !== 'axiom_agent') {
    throw new Error('names.json python distribution/import mismatch');
  }
  if (!Array.isArray(names.candidates?.python) || names.candidates.python.length !== 1 || names.candidates.python[0] !== 'axiom-native') {
    throw new Error('names.json candidates.python must be ["axiom-native"]');
  }
  for (const [suffix, wheelTag] of Object.entries(PYTHON_WHEEL_TAGS)) {
    if (!pythonMeta.wheelTags || pythonMeta.wheelTags[suffix] !== wheelTag) {
      throw new Error(`names.json python wheelTag for ${suffix} must be ${wheelTag}`);
    }
  }
  const pyprojectPath = path.join(root, 'bindings/axiom-python/pyproject.toml');
  if (!fs.existsSync(pyprojectPath)) throw new Error('bindings/axiom-python/pyproject.toml missing');
  const pyproject = fs.readFileSync(pyprojectPath, 'utf8');
  const pyVersion = /^version\s*=\s*"([^"]+)"/m.exec(pyproject);
  if (!pyVersion || pyVersion[1] !== version) {
    throw new Error(`pyproject version ${pyVersion ? pyVersion[1] : '<missing>'} != ${version}`);
  }
  if (!/^name\s*=\s*"axiom-native"/m.test(pyproject)) throw new Error('pyproject name must be axiom-native');
  if (!/^requires-python\s*=\s*">=3\.11"/m.test(pyproject)) throw new Error('pyproject requires-python must be >=3.11');
  if (!/^dependencies\s*=\s*\[\s*\]/m.test(pyproject)) throw new Error('pyproject dependencies must be empty');
  const initPath = path.join(root, 'bindings/axiom-python/src/axiom_agent/__init__.py');
  const initVersion = /^__version__\s*=\s*"([^"]+)"/m.exec(fs.readFileSync(initPath, 'utf8'));
  if (!initVersion || initVersion[1] !== version) {
    throw new Error(`axiom_agent.__version__ ${initVersion ? initVersion[1] : '<missing>'} != ${version}`);
  }
  const pyLicense = path.join(root, 'bindings/axiom-python/LICENSE');
  if (!fs.existsSync(pyLicense) || !fs.readFileSync(pyLicense).equals(fs.readFileSync(path.join(root, 'LICENSE')))) {
    throw new Error('bindings/axiom-python/LICENSE must match root LICENSE');
  }
  const header = headerExports();
  const required = new Set(REQUIRED_SYMBOLS);
  const missing = REQUIRED_SYMBOLS.filter((sym) => !header.has(sym));
  const extra = [...header].filter((sym) => !required.has(sym));
  if (missing.length > 0 || extra.length > 0) {
    throw new Error(`REQUIRED_SYMBOLS drift from include/axiom/axiom.h (missing: ${missing.join(', ') || 'none'}; extra: ${extra.join(', ') || 'none'})`);
  }
}

function ensureSdkBuilt() {
  const buildDir = path.join(root, 'build/sdk');
  if (!fs.existsSync(path.join(buildDir, 'CMakeCache.txt'))) {
    run('cmake', ['-S', '.', '-B', 'build/sdk', '-G', 'Ninja', '-DCMAKE_BUILD_TYPE=Release', '-DAXIOM_BUILD_QT=ON']);
  }
  run('cmake', ['--build', 'build/sdk']);
  fs.rmSync(path.join(stageRoot, 'install'), { recursive: true, force: true });
  run('cmake', ['--install', 'build/sdk', '--prefix', path.join(stageRoot, 'install')]);
}

function stage() {
  const version = readWorkspaceVersion();
  checkVersionConsistency(version);
  run(process.execPath, ['scripts/names.mjs', '--check', '--rehearsal']);
  run('cargo', ['run', '-q', '-p', 'axiom-agent-core', '--example', 'export_schema', '--', '--check']);
  ensureSdkBuilt();
  const packageArgs = ['package', '--workspace', '--exclude', 'axiom-napi', '--locked', '--allow-dirty'];
  if (process.env.AXIOM_RELEASE_SKIP_CARGO_VERIFY === '1') packageArgs.push('--no-verify');
  run('cargo', packageArgs);
  run('npm', ['--prefix', 'bindings/axiom-napi', 'run', 'pack:platform']);

  fs.rmSync(distDir, { recursive: true, force: true });
  fs.mkdirSync(distDir, { recursive: true });
  const platform = platformInfo();
  const sdkBase = `AxIom-${version}-${platform.sdkName}`;
  const sdkArchiveName = `${sdkBase}.${platform.archive}`;

  // Assemble SDK tree.
  const sdkTree = path.join(stageRoot, sdkBase);
  fs.rmSync(sdkTree, { recursive: true, force: true });
  copyTree(path.join(stageRoot, 'install'), sdkTree);
  fs.copyFileSync(path.join(root, 'LICENSE'), path.join(sdkTree, 'LICENSE'));
  fs.mkdirSync(path.join(sdkTree, 'docs'), { recursive: true });
  fs.copyFileSync(path.join(root, 'docs/embedding.md'), path.join(sdkTree, 'docs/embedding.md'));
  fs.copyFileSync(path.join(root, 'docs/observability.md'), path.join(sdkTree, 'docs/observability.md'));
  fs.copyFileSync(path.join(root, 'crates/axiom-capi/ABI.md'), path.join(sdkTree, 'ABI.md'));
  fs.mkdirSync(path.join(sdkTree, 'schema'), { recursive: true });
  for (const f of ['config.v1.json', 'events.v1.json', 'config.v2.json', 'events.v2.json']) fs.copyFileSync(path.join(root, 'schema', f), path.join(sdkTree, 'schema', f));
  fs.mkdirSync(path.join(sdkTree, 'bindings/axiom-qt'), { recursive: true });
  for (const f of ['AxiomClient.h', 'AxiomClient.cpp']) {
    fs.copyFileSync(path.join(root, 'bindings/axiom-qt', f), path.join(sdkTree, 'bindings/axiom-qt', f));
  }
  const nativeVerification = verifyNativeArtifacts(sdkTree, platform);

  if (platform.archive === 'zip') {
    const entries = walkFiles(sdkTree).map(({ rel, full }) => ({ name: rel, data: fs.readFileSync(full) }));
    fs.writeFileSync(path.join(distDir, sdkArchiveName), createZip(entries));
  } else {
    run('tar', ['-czf', path.join(distDir, sdkArchiveName), '-C', sdkTree, '.']);
  }

  // Rust crates (already verified by cargo package above).
  for (const name of ['axiom-agent-core', 'axiom-agent-providers', 'axiom-agent-runtime', 'axiom-agent-capi', 'axiom-agent-tauri']) {
    const src = path.join(root, 'target/package', `${name}-${version}.crate`);
    if (!fs.existsSync(src)) throw new Error(`missing packaged crate ${src}`);
    fs.copyFileSync(src, path.join(distDir, path.basename(src)));
  }

  // npm main tarball and current-platform subpackage (assembled by pack:platform).
  const names = JSON.parse(fs.readFileSync(path.join(root, 'release/names.json'), 'utf8'));
  // npm pack mangles scoped names to flat tarball names: @axiom-native/agent -> axiom-native-agent-<v>.tgz
  const npmTarballName = (pkgName) => `${pkgName.replace(/^@([^/]+)\//, '$1-')}-${version}.tgz`;
  const mainTgzName = npmTarballName(names.npm.main);
  const mainTgzSrc = path.join(root, 'build/npm-platform', mainTgzName);
  if (!fs.existsSync(mainTgzSrc)) throw new Error(`npm main tarball not produced: ${mainTgzSrc}`);
  const mainTgz = path.join(distDir, mainTgzName);
  fs.copyFileSync(mainTgzSrc, mainTgz);
  const platformPkg = JSON.parse(fs.readFileSync(path.join(root, 'release/names.json'), 'utf8')).npm.platformPackages[platform.suffix];
  const platformTgzName = npmTarballName(platformPkg);
  const platformTgzSrc = path.join(root, 'build/npm-platform', platformTgzName);
  if (!fs.existsSync(platformTgzSrc)) throw new Error(`platform tarball missing: ${platformTgzSrc}`);
  fs.copyFileSync(platformTgzSrc, path.join(distDir, platformTgzName));

  // Python wheel for the current platform, with native export/identifier checks.
  const pythonWheel = buildPythonWheel(version, platform, names);

  // Schemas, docs, examples for auditability.
  fs.mkdirSync(path.join(distDir, 'schema'), { recursive: true });
  for (const f of ['config.v1.json', 'events.v1.json', 'config.v2.json', 'events.v2.json']) fs.copyFileSync(path.join(root, 'schema', f), path.join(distDir, 'schema', f));
  fs.copyFileSync(path.join(root, 'crates/axiom-capi/ABI.md'), path.join(distDir, 'ABI.md'));
  fs.copyFileSync(path.join(root, 'docs/embedding.md'), path.join(distDir, 'embedding.md'));
  const exampleSkip = new Set(['node_modules', 'target', 'dist', 'gen', 'build', 'package-lock.json', '__pycache__', '.ruff_cache']);
  for (const example of ['electron', 'tauri', 'qt', 'python-cli']) {
    const src = path.join(root, 'examples', example);
    if (fs.existsSync(src)) copyTree(src, path.join(distDir, 'examples', example), exampleSkip);
  }

  const manifest = {
    schema: 1,
    version,
    platform: platform.suffix,
    sdkArchive: sdkArchiveName,
    npmMainTarball: path.basename(mainTgz),
    npmPlatformTarball: platformTgzName,
    crates: ['axiom-agent-core', 'axiom-agent-providers', 'axiom-agent-runtime', 'axiom-agent-capi', 'axiom-agent-tauri'].map((n) => `${n}-${version}.crate`),
    nativeVerification,
    pythonWheel: pythonWheel.wheelName,
    pythonWheelVerification: pythonWheel.record,
  };
  fs.writeFileSync(path.join(distDir, `staging-${platform.suffix}.json`), JSON.stringify(manifest, null, 2) + '\n');

  // SHA256SUMS over every file in dist except SHA256SUMS itself.
  const files = walkFiles(distDir).filter(({ rel }) => rel !== 'SHA256SUMS').sort((a, b) => a.rel.localeCompare(b.rel));
  const lines = files.map(({ rel, full }) => `${sha256(full)}  ${rel}`);
  fs.writeFileSync(path.join(distDir, 'SHA256SUMS'), lines.join('\n') + '\n');
  console.log(`release stage complete: ${files.length + 1} files in dist/ for ${platform.suffix}`);
}

function verifyTarPackage(tgz, expectedName, expectedVersion, extraCheck) {
  const entries = readTarGz(fs.readFileSync(tgz));
  const pkgJson = entries.get('package/package.json');
  if (!pkgJson) throw new Error(`${path.basename(tgz)}: missing package/package.json`);
  const pkg = JSON.parse(pkgJson.toString('utf8'));
  if (pkg.name !== expectedName) throw new Error(`${path.basename(tgz)}: name ${pkg.name} != ${expectedName}`);
  if (pkg.version !== expectedVersion) throw new Error(`${path.basename(tgz)}: version ${pkg.version} != ${expectedVersion}`);
  if (extraCheck) extraCheck(entries, pkg);
  return { entries, pkg };
}

function verifyStagedTree() {
  const errors = [];
  const check = (cond, message) => { if (!cond) errors.push(message); };
  const version = readWorkspaceVersion();
  checkVersionConsistency(version);
  const names = JSON.parse(fs.readFileSync(path.join(root, 'release/names.json'), 'utf8'));

  // SHA256SUMS must cover exactly every staged file.
  const sumsPath = path.join(distDir, 'SHA256SUMS');
  if (!fs.existsSync(sumsPath)) throw new Error('dist/SHA256SUMS missing');
  const sums = new Map();
  for (const line of fs.readFileSync(sumsPath, 'utf8').split(/\r?\n/)) {
    if (!line.trim()) continue;
    const m = /^([0-9a-f]{64})  (.+)$/.exec(line);
    if (!m) { errors.push(`bad SHA256SUMS line: ${line}`); continue; }
    sums.set(m[2], m[1]);
  }
  const distFiles = walkFiles(distDir).filter(({ rel }) => rel !== 'SHA256SUMS');
  const relSet = new Set(distFiles.map(({ rel }) => rel));
  for (const [rel, digest] of sums) {
    if (!relSet.has(rel)) { errors.push(`SHA256SUMS lists missing file ${rel}`); continue; }
    const actual = sha256(path.join(distDir, rel));
    if (actual !== digest) errors.push(`checksum mismatch for ${rel}`);
  }
  for (const rel of relSet) if (!sums.has(rel)) errors.push(`file not listed in SHA256SUMS: ${rel}`);

  // Schema/doc copies must match repository source.
  const schemaNames = ['config.v1.json', 'events.v1.json', 'config.v2.json', 'events.v2.json'];
  for (const f of schemaNames) {
    if (!fs.existsSync(path.join(distDir, 'schema', f))) errors.push(`missing dist/schema/${f}`);
    else if (sha256(path.join(distDir, 'schema', f)) !== sha256(path.join(root, 'schema', f))) errors.push(`dist/schema/${f} differs from repository schema`);
  }
  for (const [rel, src] of [['ABI.md', 'crates/axiom-capi/ABI.md'], ['embedding.md', 'docs/embedding.md']]) {
    if (!fs.existsSync(path.join(distDir, rel))) errors.push(`missing dist/${rel}`);
    else {
      // Normalize CRLF: staged docs come from Linux CI (LF) while a Windows checkout of the
      // repository has CRLF; only real content differences should fail.
      const norm = (f) => fs.readFileSync(f).toString('utf8').replace(/\r\n/g, '\n');
      if (norm(path.join(distDir, rel)) !== norm(path.join(root, src))) errors.push(`dist/${rel} differs from ${src}`);
    }
  }

  // Staging manifests.
  const manifests = distFiles.filter(({ rel }) => /^staging-[^.]+\.json$/.test(rel)).map(({ full }) => JSON.parse(fs.readFileSync(full, 'utf8')));
  if (manifests.length === 0) errors.push('no staging-<platform>.json manifest found');
  for (const manifest of manifests) {
    if (manifest.version !== version) errors.push(`manifest version ${manifest.version} != ${version}`);
    if (!fs.existsSync(path.join(distDir, manifest.sdkArchive))) errors.push(`missing SDK archive ${manifest.sdkArchive}`);
    if (!fs.existsSync(path.join(distDir, manifest.npmPlatformTarball))) errors.push(`missing platform tarball ${manifest.npmPlatformTarball}`);
    for (const crate of manifest.crates || []) if (!fs.existsSync(path.join(distDir, crate))) errors.push(`missing crate ${crate}`);
    const nv = manifest.nativeVerification;
    check(Boolean(nv && nv.symbolsComplete === true), `${manifest.platform}: native symbol verification missing`);
    if (manifest.platform !== 'win32-x64-msvc') {
      const expectedId = manifest.platform.startsWith('darwin') ? '@rpath/libaxiom.dylib' : 'libaxiom.so.1';
      check(Boolean(nv && nv.dynamicId === expectedId),
        `${manifest.platform}: native dynamic identifier verification missing (${expectedId})`);
    }
    check(Object.hasOwn(PYTHON_NATIVE_NAMES, manifest.platform), `${manifest.platform}: unsupported Python wheel platform`);
    const pv = manifest.pythonWheelVerification;
    check(Boolean(pv && typeof pv === 'object' && !Array.isArray(pv)), `${manifest.platform}: pythonWheelVerification missing`);
    const wheelName = manifest.pythonWheel;
    check(typeof wheelName === 'string' && wheelName.endsWith('.whl') && path.basename(wheelName) === wheelName,
      `${manifest.platform}: pythonWheel missing or not a wheel filename`);
    if (typeof wheelName === 'string' && path.basename(wheelName) === wheelName) {
      const wheelPath = path.join(distDir, wheelName);
      if (!fs.existsSync(wheelPath)) errors.push(`${manifest.platform}: missing Python wheel ${wheelName}`);
      else if (Object.hasOwn(PYTHON_NATIVE_NAMES, manifest.platform)) {
        for (const error of validatePythonWheel(wheelPath, version, manifest.platform, names, pv || {})) {
          errors.push(`${manifest.platform}: ${error}`);
        }
      }
    }
  }
  const manifestPlatforms = manifests.map((manifest) => manifest.platform);
  if (new Set(manifestPlatforms).size !== manifestPlatforms.length) {
    errors.push(`duplicate staging manifest platform: ${manifestPlatforms.join(', ')}`);
  }
  if (manifests.length !== 1) {
    for (const suffix of Object.keys(PYTHON_WHEEL_TAGS)) {
      check(manifestPlatforms.includes(suffix), `merged staging set missing Python wheel manifest for ${suffix}`);
    }
  }
  const declaredWheels = new Set(manifests.map((manifest) => manifest.pythonWheel).filter(Boolean));
  for (const { rel } of distFiles) {
    if (rel.endsWith('.whl')) check(declaredWheels.has(rel), `Python wheel not declared in any staging manifest: ${rel}`);
  }

  // Rust crates: name/version inside package/Cargo.toml.
  for (const name of ['axiom-agent-core', 'axiom-agent-providers', 'axiom-agent-runtime', 'axiom-agent-capi', 'axiom-agent-tauri']) {
    const file = path.join(distDir, `${name}-${version}.crate`);
    if (!fs.existsSync(file)) { errors.push(`missing crate ${name}-${version}.crate`); continue; }
    try {
      const entries = readTarGz(fs.readFileSync(file));
      const toml = entries.get(`package/Cargo.toml`) || entries.get(`${name}-${version}/Cargo.toml`);
      if (!toml) errors.push(`${name} crate missing Cargo.toml`);
      else {
        const text = toml.toString('utf8');
        const vm = new RegExp(`^version\\s*=\\s*"${version.replace(/\./g, '\\.')}"`, 'm').test(text);
        check(vm, `${name} crate Cargo.toml version mismatch`);
      }
    } catch (err) {
      errors.push(`${name} crate unreadable: ${err.message}`);
    }
  }

  // npm main package.
  const mainName = names.npm.main;
  const mainTgz = path.join(distDir, `${mainName.replace(/^@([^/]+)\//, '$1-')}-${version}.tgz`);
  if (!fs.existsSync(mainTgz)) errors.push(`missing npm main tarball ${path.basename(mainTgz)}`);
  else {
    try {
      verifyTarPackage(mainTgz, mainName, version, (entries, pkg) => {
        check(entries.has('package/dist/index.js'), 'npm main tarball missing dist/index.js');
        check(!Array.from(entries.keys()).some((k) => k.endsWith('.node')), 'npm main tarball must not embed platform binary');
        check(!Array.from(entries.keys()).some((k) => k.endsWith('.tgz')), 'npm main tarball must not embed nested tarballs');
        for (const suffix of Object.keys(names.npm.platformPackages)) {
          const depName = names.npm.platformPackages[suffix];
          check(pkg.optionalDependencies && pkg.optionalDependencies[depName] === version, `npm main optionalDependencies missing ${depName}@${version}`);
        }
      });
    } catch (err) { errors.push(err.message); }
  }

  // Platform tarballs present in dist. Names are npm-mangled: @scope/name-<suffix> -> scope-name-<suffix>,
  // unscoped axiom-agent-node-<suffix>. Match the mangled form of every known platform package.
  const platformTgzBases = new Set(
    Object.values(names.npm.platformPackages).map((p) => `${p.replace(/^@([^/]+)\//, '$1-')}-${version}.tgz`)
  );
  const platformTarballs = distFiles.filter(({ rel }) => platformTgzBases.has(rel) && rel !== path.basename(mainTgz));
  const suffixOsCpu = {
    'win32-x64-msvc': { os: ['win32'], cpu: ['x64'] },
    'darwin-arm64': { os: ['darwin'], cpu: ['arm64'] },
    'linux-x64-gnu': { os: ['linux'], cpu: ['x64'], libc: ['glibc'] },
  };
  if (platformTarballs.length === 0) errors.push('no npm platform tarball staged');
  const mangle = (pkgName) => pkgName.replace(/^@([^/]+)\//, '$1-');
  for (const { rel, full } of platformTarballs) {
    let matchedSuffix = null;
    for (const [suffix, pkgName] of Object.entries(names.npm.platformPackages)) {
      if (path.basename(rel) === `${mangle(pkgName)}-${version}.tgz`) matchedSuffix = suffix;
    }
    if (!matchedSuffix) { errors.push(`unexpected npm tarball name ${rel}`); continue; }
    try {
      verifyTarPackage(full, names.npm.platformPackages[matchedSuffix], version, (entries, pkg) => {
        check(entries.has(`package/axiom-napi.${matchedSuffix}.node`), `${rel} missing native binary`);
        const want = suffixOsCpu[matchedSuffix];
        for (const key of ['os', 'cpu', 'libc']) {
          if (want[key]) check(JSON.stringify(pkg[key]) === JSON.stringify(want[key]), `${rel} ${key} metadata mismatch`);
        }
      });
    } catch (err) { errors.push(err.message); }
  }

  // SDK archives.
  for (const manifest of manifests) {
    const archivePath = path.join(distDir, manifest.sdkArchive);
    if (!fs.existsSync(archivePath)) continue;
    let entries;
    try {
      entries = manifest.sdkArchive.endsWith('.zip')
        ? readZip(fs.readFileSync(archivePath))
        : readTarGz(fs.readFileSync(archivePath));
    } catch (err) {
      errors.push(`${manifest.sdkArchive}: unreadable archive: ${err.message}`);
      continue;
    }
    const normalized = new Map();
    for (const [k, v] of entries) normalized.set(k.replace(/^\.\//, ''), v);
    for (const req of [
      'include/axiom/axiom.h',
      'include/axiom/axiom.hpp',
      'LICENSE',
      'docs/embedding.md',
      'ABI.md',
      'schema/config.v1.json',
      'schema/events.v1.json',
      'schema/config.v2.json',
      'schema/events.v2.json',
      'lib/cmake/AxIom/AxIomConfig.cmake',
      'lib/cmake/AxIom/AxIomConfigVersion.cmake',
      'bindings/axiom-qt/AxiomClient.h',
      'bindings/axiom-qt/AxiomClient.cpp',
    ]) {
      check(normalized.has(req), `${manifest.sdkArchive}: missing ${req}`);
    }
    const qtLib = manifest.platform === 'win32-x64-msvc' ? 'lib/axiom-qt.lib' : 'lib/libaxiom-qt.a';
    check(normalized.has(qtLib), `${manifest.sdkArchive}: missing ${qtLib} (SDK must be built with Qt6 Core available)`);
    const versionFile = normalized.get('lib/cmake/AxIom/AxIomConfigVersion.cmake');
    if (versionFile) check(versionFile.toString('utf8').includes(`PACKAGE_VERSION "${version}"`), `${manifest.sdkArchive}: CMake version mismatch`);
    if (manifest.platform === 'win32-x64-msvc') {
      const dll = normalized.get('bin/axiom.dll');
      if (!dll) errors.push(`${manifest.sdkArchive}: missing bin/axiom.dll`);
      else {
        try {
          const exports = new Set(peExports(dll));
          for (const sym of missingAxiomSymbols(REQUIRED_SYMBOLS, exports)) {
            errors.push(`${manifest.sdkArchive}: DLL missing export ${sym}`);
          }
        } catch (err) { errors.push(`${manifest.sdkArchive}: export check failed: ${err.message}`); }
      }
      check(normalized.has('lib/axiom.lib') && normalized.has('lib/axiom_static.lib'), `${manifest.sdkArchive}: missing Windows libraries`);
    } else {
      const libEntry = manifest.platform.startsWith('darwin') ? 'lib/libaxiom.dylib' : `lib/libaxiom.so.${version}`;
      check(normalized.has(libEntry) || normalized.has('lib/libaxiom.so.1'), `${manifest.sdkArchive}: missing shared library`);
      check(normalized.has('lib/libaxiom.a'), `${manifest.sdkArchive}: missing static library`);
      if (!manifest.platform.startsWith('darwin')) {
        const sonameLink = normalized.get('lib/libaxiom.so.1');
        const genericLink = normalized.get('lib/libaxiom.so');
        check(Boolean(sonameLink && sonameLink.toString('utf8') === `symlink:libaxiom.so.${version}`),
          `${manifest.sdkArchive}: lib/libaxiom.so.1 must be a symlink to libaxiom.so.${version}`);
        check(Boolean(genericLink && genericLink.toString('utf8') === 'symlink:libaxiom.so.1'),
          `${manifest.sdkArchive}: lib/libaxiom.so must be a symlink to libaxiom.so.1`);
      }
    }
  }

  if (errors.length > 0) {
    for (const e of errors) console.error(`release verify FAIL: ${e}`);
    process.exit(1);
  }
  // Re-check the staged raw parity outputs read-only (never regenerate them here).
  run(process.execPath, ['scripts/parity.mjs', '--verify-only']);
  console.log(`release verify ok: ${manifests.length} platform staging set(s), version ${version}`);
}

try {
  if (mode === 'stage') stage();
  else verifyStagedTree();
} catch (err) {
  console.error(`release ${mode} failed:`, err && err.message ? err.message : err);
  process.exit(1);
}
