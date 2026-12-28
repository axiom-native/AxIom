import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { missingAxiomSymbols, parseAxiomHeaderExports } from './abi.mjs';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const headerPath = path.join(root, 'include/axiom/axiom.h');

const PREVIOUSLY_OMITTED = [
  'axiom_session_restore',
  'axiom_session_list_info',
  'axiom_session_cancel_invocation',
  'axiom_session_set_context',
  'axiom_tool_progress',
  'axiom_hook_register',
  'axiom_hook_unregister',
  'axiom_hook_respond',
  'axiom_action_register',
  'axiom_action_unregister',
];

test('real generated header declares all 34 baseline exports', () => {
  const exports = parseAxiomHeaderExports(fs.readFileSync(headerPath, 'utf8'));
  assert.equal(exports.length, 34);
  assert.deepEqual(exports, [...exports].sort());
  assert.equal(new Set(exports).size, exports.length);
  for (const symbol of PREVIOUSLY_OMITTED) assert.ok(exports.includes(symbol), `missing ${symbol}`);
  assert.ok(!exports.includes('axiom_log_callback_t'));
  assert.ok(!exports.includes('axiom_runtime_t'));
  assert.ok(!exports.includes('axiom_stream_t'));
});

test('parser ignores comments, types, and callback typedefs', () => {
  const fixture = `
/* axiom_commented_out(void) must not be collected */
// axiom_line_commented(void) must not be collected
typedef struct axiom_opaque_t axiom_opaque_t;
typedef void (*axiom_callback_t)(int32_t level, const char *message);
#define AXIOM_OK 0
#ifdef __cplusplus
extern "C" {
#endif
AXIOM_API uint32_t axiom_first(void);
AXIOM_API
int32_t axiom_second(struct axiom_opaque_t *handle,
                     const char *value);
#ifdef __cplusplus
}
#endif
`;
  assert.deepEqual(parseAxiomHeaderExports(fixture), ['axiom_first', 'axiom_second']);
});

test('missingAxiomSymbols reports absent exports by name', () => {
  const expected = ['axiom_action_register', 'axiom_hook_register', 'axiom_version'];
  const actual = new Set(['axiom_action_register', 'axiom_version']);
  assert.deepEqual(missingAxiomSymbols(expected, actual), ['axiom_hook_register']);
});
