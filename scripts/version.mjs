// Lockstep version preflight and bump CLI.
// Usage:
//   node scripts/version.mjs --check [--release]
//   node scripts/version.mjs --bump <semver>
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  bumpVersion,
  checkReleaseChangelog,
  checkVersionConsistency,
  readWorkspaceVersion,
} from './lib/version.mjs';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);

function fail(message) {
  console.error(`version check failed: ${message}`);
  process.exit(1);
}

if (args.includes('--print-version')) {
  console.log(readWorkspaceVersion(root));
} else if (args.includes('--check')) {
  const result = checkVersionConsistency(root);
  if (result.errors.length > 0) {
    for (const error of result.errors) console.error(`version check failed: ${error}`);
    process.exit(1);
  }
  if (args.includes('--release')) {
    const changelog = checkReleaseChangelog(root);
    if (changelog.error) fail(changelog.error);
  }
  console.log(
    `version check ok: ${result.version} (${result.files.length} versioned locations${args.includes('--release') ? ', release changelog present' : ''})`,
  );
} else if (args.includes('--bump')) {
  const index = args.indexOf('--bump');
  const newVersion = args[index + 1];
  if (!newVersion || newVersion.startsWith('--')) fail('usage: node scripts/version.mjs --bump <semver>');
  try {
    const result = bumpVersion(root, newVersion);
    console.log(`bumped version ${result.oldVersion} -> ${result.version}`);
    for (const file of result.changed) console.log(`  updated ${file}`);
    const check = checkVersionConsistency(root);
    if (check.errors.length > 0) {
      for (const error of check.errors) console.error(`version check failed: ${error}`);
      process.exit(1);
    }
    console.log(`version check ok: ${check.version} (${check.files.length} versioned locations)`);
    console.log('remember to update CHANGELOG.md and release/names.json when adding a new ecosystem');
  } catch (error) {
    fail(error instanceof Error ? error.message : String(error));
  }
} else {
  console.error('usage: node scripts/version.mjs --check [--release] | --bump <semver>');
  process.exit(2);
}
