import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as NodeServices from '@effect/platform-node/NodeServices';
import { describe, expect, it } from '@effect/vitest';
import * as ConfigProvider from 'effect/ConfigProvider';
import * as Effect from 'effect/Effect';
import * as Layer from 'effect/Layer';
import * as TestConsole from 'effect/testing/TestConsole';
import { onTestFinished } from 'vitest';
import { Settings } from './settings.ts';

const loadSettings = ({
  resourcesRaw,
  env = {},
}: {
  resourcesRaw?: string;
  env?: Record<string, string>;
} = {}) => {
  const rootDir = mkdtempSync(join(tmpdir(), 'pollock-settings-'));
  onTestFinished(() => rmSync(rootDir, { recursive: true, force: true }));
  const configDir = join(rootDir, 'config');
  const stateDir = join(rootDir, 'state');
  if (resourcesRaw !== undefined) {
    writeFileSync(join(rootDir, 'resources.json'), resourcesRaw);
  }
  const layer = Layer.fresh(
    Settings.layer.pipe(
      Layer.provide(
        ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            POLLOCK_CONFIG_DIR: resourcesRaw === undefined ? configDir : rootDir,
            POLLOCK_STATE_DIR: stateDir,
            ...env,
          }),
        ),
      ),
      Layer.provide(NodeServices.layer),
    ),
  );
  return {
    rootDir,
    stateDir,
    effect: Settings.use(Effect.succeed).pipe(Effect.provide(layer)),
  };
};

const lastReportedError = Effect.gen(function* () {
  const lines = yield* TestConsole.errorLines;
  const last = lines.at(-1);
  if (typeof last !== 'string') throw new Error(`expected string error line, got ${String(last)}`);
  return JSON.parse(last).error as { code: string; message: string; exitCode: number };
});

describe('Settings', () => {
  it.effect('hydrates documented defaults when resources.json is missing or partial', () => {
    const { effect } = loadSettings({
      resourcesRaw: JSON.stringify({
        vm: { up: 'start-vm', down: 'stop-vm' },
        shared: { capacity: 'unlimited' },
        gpu: { capacity: 2, up: 'start-gpu', upTimeout: '30s', down: 'stop-gpu', idleAfter: '2m' },
      }),
    });
    return Effect.gen(function* () {
      const settings = yield* effect;
      expect(settings.timings).toEqual({
        pollMs: 1_000,
        staleMs: 15_000,
        ticketGraceMs: 120_000,
      });
      expect(settings.resource('vm')).toEqual({
        name: 'vm',
        capacity: 1,
        up: { command: 'start-vm', timeoutMs: 300_000 },
        down: { command: 'stop-vm', timeoutMs: 300_000, idleAfterMs: 600_000 },
      });
      expect(settings.resource('shared').capacity).toBe(Number.POSITIVE_INFINITY);
      expect(settings.resource('gpu')).toEqual({
        name: 'gpu',
        capacity: 2,
        up: { command: 'start-gpu', timeoutMs: 30_000 },
        down: { command: 'stop-gpu', timeoutMs: 300_000, idleAfterMs: 120_000 },
      });
      expect(settings.resource('unconfigured')).toEqual({
        name: 'unconfigured',
        capacity: 1,
        up: undefined,
        down: undefined,
      });
    });
  });

  it.effect.each([
    ['malformed JSON', '{not json'],
    ['unknown property', JSON.stringify({ vm: { ttl: '10m' } })],
    ['zero capacity', JSON.stringify({ vm: { capacity: 0 } })],
    ['negative capacity', JSON.stringify({ vm: { capacity: -1 } })],
    ['fractional capacity', JSON.stringify({ vm: { capacity: 1.5 } })],
    ['invalid resource name key', JSON.stringify({ 'bad/name': { capacity: 1 } })],
    ['upTimeout without up', JSON.stringify({ vm: { upTimeout: '1m' } })],
    ['idleAfter without down', JSON.stringify({ vm: { idleAfter: '5m' } })],
    ['downTimeout without down', JSON.stringify({ vm: { downTimeout: '2m' } })],
    ['invalid hook duration', JSON.stringify({ vm: { up: 'true', upTimeout: 'soon' } })],
  ])('rejects resources.json with %s as UsageError (exit 2)', ([, resourcesRaw]) => {
    const { effect } = loadSettings({ resourcesRaw });
    return Effect.gen(function* () {
      const failure = yield* Effect.flip(effect);
      expect(failure).toMatchObject({ _tag: 'Reported', exitCode: 2 });
      const error = yield* lastReportedError;
      expect(error).toMatchObject({ code: 'UsageError', exitCode: 2 });
      expect(error.message).toContain('resources.json is not a valid config');
    });
  });

  it.effect('allows zero POLLOCK_TICKET_GRACE but rejects zero POLLOCK_STALE_AFTER', () => {
    const zeroGrace = loadSettings({ env: { POLLOCK_TICKET_GRACE: '0s' } });
    const zeroStale = loadSettings({ env: { POLLOCK_STALE_AFTER: '0s' } });
    return Effect.gen(function* () {
      const settings = yield* zeroGrace.effect;
      expect(settings.timings.ticketGraceMs).toBe(0);

      const failure = yield* Effect.flip(zeroStale.effect);
      expect(failure).toMatchObject({ _tag: 'Reported', exitCode: 2 });
      const error = yield* lastReportedError;
      expect(error.message).toContain('POLLOCK_STALE_AFTER');
      expect(error.message).toContain('non-zero');
    });
  });

  it.effect('treats empty POLLOCK_CONFIG_DIR as unset and falls back to XDG_CONFIG_HOME', () => {
    const rootDir = mkdtempSync(join(tmpdir(), 'pollock-xdg-'));
    onTestFinished(() => rmSync(rootDir, { recursive: true, force: true }));
    const xdgConfig = join(rootDir, 'xdg-config');
    const { effect } = loadSettings({
      env: { POLLOCK_CONFIG_DIR: '', XDG_CONFIG_HOME: xdgConfig },
    });
    return Effect.gen(function* () {
      const settings = yield* effect;
      expect(settings.configFile).toBe(join(xdgConfig, 'pollock', 'resources.json'));
    });
  });
});
