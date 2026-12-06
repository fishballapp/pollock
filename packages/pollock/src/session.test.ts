import { describe, expect, it } from 'vitest';
import { resolveSession } from './session.ts';

describe('resolveSession', () => {
  it('prefers --session, then POLLOCK_SESSION, T3CODE_THREAD_ID, CLAUDE_CODE_SESSION_ID, CODEX_THREAD_ID', () => {
    const allVars = {
      POLLOCK_SESSION: 'pollock-id',
      T3CODE_THREAD_ID: 't3-id',
      CLAUDE_CODE_SESSION_ID: 'claude-id',
      CODEX_THREAD_ID: 'codex-id',
    };
    expect(resolveSession({ flag: 'flag-id', env: allVars })).toBe('flag-id');
    expect(resolveSession({ flag: undefined, env: allVars })).toBe('pollock-id');
    expect(
      resolveSession({ flag: undefined, env: { ...allVars, POLLOCK_SESSION: undefined } }),
    ).toBe('t3-id');
    expect(
      resolveSession({
        flag: undefined,
        env: { ...allVars, POLLOCK_SESSION: undefined, T3CODE_THREAD_ID: undefined },
      }),
    ).toBe('claude-id');
    expect(resolveSession({ flag: undefined, env: { CODEX_THREAD_ID: 'codex-id' } })).toBe(
      'codex-id',
    );
  });

  it('trims environment variables and skips blank values', () => {
    expect(
      resolveSession({
        flag: undefined,
        env: {
          POLLOCK_SESSION: '   ',
          T3CODE_THREAD_ID: '',
          CLAUDE_CODE_SESSION_ID: '  claude-trimmed  ',
        },
      }),
    ).toBe('claude-trimmed');
    expect(resolveSession({ flag: undefined, env: { POLLOCK_SESSION: '  ' } })).toBeUndefined();
  });
});
