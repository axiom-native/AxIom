// Python interpreter selection without shell shims.
// AXIOM_PYTHON always wins so CI can point at an isolated venv interpreter;
// otherwise fall back to the conventional per-platform command name.

export function pythonExecutable() {
  const configured = process.env.AXIOM_PYTHON;
  if (configured) return configured;
  return process.platform === 'win32' ? 'python' : 'python3';
}
