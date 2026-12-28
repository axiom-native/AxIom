// Restrictive temporary npm userconfig outside the repository, always removed after use.
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export async function withTemporaryNpmUserConfig(token, fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'axiom-npm-auth-'));
  const userconfigPath = path.join(dir, '.npmrc');
  try {
    if (process.platform !== 'win32') fs.chmodSync(dir, 0o700);
    fs.writeFileSync(
      userconfigPath,
      `//registry.npmjs.org/:_authToken=${token}\nregistry=https://registry.npmjs.org/\n`,
      { mode: 0o600 },
    );
    if (process.platform !== 'win32') fs.chmodSync(userconfigPath, 0o600);
    return await fn(userconfigPath);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}
