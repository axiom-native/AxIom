// Derive the expected C ABI export set from the canonical generated header.

// Remove C/C++ comments so commented examples cannot become expected symbols.
function stripComments(text) {
  return text
    .replace(/\/\*[\s\S]*?\*\//g, (comment) => comment.replace(/[^\n]/g, ' '))
    .replace(/\/\/[^\n]*/g, '');
}

export function parseAxiomHeaderExports(text) {
  const code = stripComments(text);
  const names = new Set();
  for (const match of code.matchAll(/\b(axiom_[a-z0-9_]+)\s*\(/g)) {
    names.add(match[1]);
  }
  return [...names].sort();
}

export function missingAxiomSymbols(expected, actualSet) {
  return expected.filter((name) => !actualSet.has(name));
}
