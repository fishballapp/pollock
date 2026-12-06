// In-process command flows over the real SQLite store, settings and signals layers, driven by
// Effect's TestClock and a Deferred-gated fake Processes edge so every timing and interleaving
// test is deterministic.
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as NodeServices from '@effect/platform-node/NodeServices';
import { describe, expect, it } from '@effect/vitest';
import * as ConfigProvider from 'effect/ConfigProvider';
import * as Deferred from 'effect/Deferred';
import * as Effect from 'effect/Effect';
import * as Fiber from 'effect/Fiber';
import * as Layer from 'effect/Layer';
import * as TestClock from 'effect/testing/TestClock';
import * as TestConsole from 'effect/testing/TestConsole';
import { onTestFinished } from 'vitest';
import { claimHook, finishHook, heartbeatWatcher, watchStep } from './leases.ts';
import { Locks } from './locks.ts';
import { type HookOutcome, Processes } from './processes.ts';
import { Settings } from './settings.ts';
import { makeSignals, Signals } from './signals.ts';
import { Store } from './store.ts';

const TEST_NOW = Temporal.Instant.from('2026-06-15T12:00:00Z').epochMilliseconds;
const OTHER_WATCHER_PID = globalThis.process.pid + 1;

type HookRun = {
  readonly command: string;
  readonly logFile: string;
  readonly env: Record<string, string>;
};

const makeFakeProcesses = ({
  onHook = () => Effect.succeed<HookOutcome>({ exit: 0, output: '' }),
  runningPids = new Set<number>(),
}: {
  onHook?: (run: HookRun) => Effect.Effect<HookOutcome>;
  runningPids?: Set<number>;
} = {}) => {
  const startedWatchers: string[] = [];
  const service = Processes.of({
    runHook: ({ hook, logFile, env }) => onHook({ command: hook.command, logFile, env }),
    startWatcher: resource =>
      Effect.sync(() => {
        startedWatchers.push(resource);
      }),
    isRunning: pid => Effect.sync(() => runningPids.has(pid)),
  });
  return { service, startedWatchers, runningPids };
};

/**
 * The real Locks, Store and Settings layers over a fresh cleaned-up temp directory, with fake
 * Processes and injectable stop signals.
 */
const withLocks = ({
  resources = {},
  pollInterval = '10ms',
  staleAfter = '1m',
  ticketGrace = '1m',
  signals = makeSignals(),
  processes = makeFakeProcesses().service,
}: {
  resources?: Record<string, unknown>;
  pollInterval?: string;
  staleAfter?: string;
  ticketGrace?: string;
  signals?: ReturnType<typeof makeSignals>;
  processes?: typeof Processes.Service;
} = {}) => {
  const rootDir = mkdtempSync(join(tmpdir(), 'pollock-locks-'));
  onTestFinished(() => rmSync(rootDir, { recursive: true, force: true }));
  const configDir = join(rootDir, 'config');
  const stateDir = join(rootDir, 'state');
  mkdirSync(configDir, { recursive: true });
  writeFileSync(join(configDir, 'resources.json'), JSON.stringify(resources));
  return Layer.fresh(
    Locks.layer.pipe(
      Layer.provideMerge(Store.layer),
      Layer.provide(Layer.succeed(Processes, processes)),
      Layer.provideMerge(Settings.layer),
      Layer.provide(
        ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            POLLOCK_STATE_DIR: stateDir,
            POLLOCK_CONFIG_DIR: configDir,
            POLLOCK_POLL_INTERVAL: pollInterval,
            POLLOCK_STALE_AFTER: staleAfter,
            POLLOCK_TICKET_GRACE: ticketGrace,
          }),
        ),
      ),
      Layer.provide(NodeServices.layer),
      Layer.provide(Layer.succeed(Signals, signals.service)),
    ),
  );
};

const acquire = (
  session: string,
  extra: { waitMs?: number; ticket?: string; note?: string } = {},
) =>
  Effect.gen(function* () {
    const locks = yield* Locks;
    return yield* locks.acquire({
      resource: 'vm',
      session,
      note: extra.note,
      ticket: extra.ticket,
      waitMs: extra.waitMs ?? Number.POSITIVE_INFINITY,
    });
  });

const release = (
  session: string | undefined,
  extra: { isForced?: boolean; leaseId?: string } = {},
) =>
  Effect.gen(function* () {
    const locks = yield* Locks;
    return yield* locks.release({
      resource: 'vm',
      session,
      leaseId: extra.leaseId,
      isForced: extra.isForced ?? false,
    });
  });

const statusOfVm = Effect.gen(function* () {
  const locks = yield* Locks;
  const { resources } = yield* locks.status({ resource: 'vm' });
  const [vm] = resources;
  if (vm === undefined) throw new Error('status has no vm');
  return vm;
});

const waitingLines = Effect.gen(function* () {
  const lines = yield* TestConsole.errorLines;
  return lines.filter(
    (line): line is string => typeof line === 'string' && line.includes('waiting, number'),
  );
});

describe('Locks', () => {
  it.effect('resumes a timed-out place by its ticket', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');

      const firstWait = yield* Effect.forkChild(acquire('b', { waitMs: 20 }));
      yield* TestClock.adjust('20 millis');
      const timedOut = yield* Fiber.join(firstWait);
      if (timedOut._tag !== 'TimedOut') throw new Error('b was granted');
      expect(timedOut).toMatchObject({
        position: 1,
        keptUntil: TEST_NOW + 20 + 60_000,
      });

      const secondWait = yield* Effect.forkChild(
        acquire('b-again', { ticket: timedOut.ticket, waitMs: 20 }),
      );
      yield* TestClock.adjust('20 millis');
      const stillWaiting = yield* Fiber.join(secondWait);
      if (stillWaiting._tag !== 'TimedOut') throw new Error('b-again was granted');
      expect(stillWaiting.ticket).toBe(timedOut.ticket);

      yield* release('a');
      const resumed = yield* acquire('b-again', { ticket: timedOut.ticket });
      expect(resumed).toMatchObject({ _tag: 'Granted', lease: { session: 'b-again' } });
    }).pipe(Effect.provide(withLocks())),
  );

  it.effect('loses a kept place once the grace period is over', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');

      const waiting = yield* Effect.forkChild(acquire('c', { waitMs: 20 }));
      yield* TestClock.adjust('20 millis');
      const lapsed = yield* Fiber.join(waiting);
      if (lapsed._tag !== 'TimedOut') throw new Error('c was granted');

      yield* TestClock.adjust('99 millis');
      expect((yield* statusOfVm).snapshot.line).toHaveLength(1);

      yield* TestClock.adjust('1 millis');
      const late = yield* acquire('c', { ticket: lapsed.ticket }).pipe(Effect.flip);
      expect(late).toMatchObject({ _tag: 'TicketGoneError' });
    }).pipe(Effect.provide(withLocks({ ticketGrace: '100ms' }))),
  );

  it.effect('times out with each holder, its note and how long it has held', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a', { note: 'driving the simulator' });
      yield* TestClock.adjust('50 millis');

      const waiting = yield* Effect.forkChild(acquire('b', { waitMs: 20 }));
      yield* TestClock.adjust('20 millis');
      const timedOut = yield* Fiber.join(waiting);
      if (timedOut._tag !== 'TimedOut') throw new Error('b was granted');
      const [holder] = timedOut.holders;
      expect(holder).toMatchObject({
        session: 'a',
        note: 'driving the simulator',
        acquiredAt: TEST_NOW,
      });
      expect(timedOut.now - (holder?.acquiredAt ?? 0)).toBe(70);
    }).pipe(Effect.provide(withLocks())),
  );

  it.effect('emits the waiting progress line only once while a holder ages past a second', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a', { note: 'building' });

      const waiting = yield* Effect.forkChild(acquire('b', { waitMs: 2_000 }));
      yield* TestClock.adjust('2 seconds');
      const timedOut = yield* Fiber.join(waiting);
      expect(timedOut._tag).toBe('TimedOut');
      expect(yield* waitingLines).toHaveLength(1);
    }).pipe(Effect.provide(withLocks({ pollInterval: '250ms' }))),
  );

  it.effect('waits without limit until the holder releases', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');

      const waiter = yield* Effect.forkChild(acquire('b'));
      yield* TestClock.adjust('1 hour');
      expect(waiter.pollUnsafe()).toBeUndefined();

      yield* release('a');
      yield* TestClock.adjust('1 minute');
      const granted = yield* Fiber.join(waiter);
      expect(granted).toMatchObject({
        _tag: 'Granted',
        lease: { session: 'b' },
        waitedMs: 3_660_000,
        isReused: false,
      });
    }).pipe(Effect.provide(withLocks({ pollInterval: '1m', staleAfter: '10m' }))),
  );

  it.effect('force-releases another session’s lease, and tells the holder later', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      const held = yield* acquire('a');
      if (held._tag !== 'Granted') throw new Error('a waited');
      const notMine = yield* release('ops').pipe(Effect.flip);
      expect(notMine).toMatchObject({ _tag: 'NotHeldError' });

      const forced = yield* release(undefined, { isForced: true });
      expect(forced).toMatchObject({ isForced: true, lease: { id: held.lease.id, session: 'a' } });

      const late = yield* release('a').pipe(Effect.flip);
      expect(late).toMatchObject({ _tag: 'NotHeldError' });
      expect(late.message).toContain(`Lease ${held.lease.id} was force-released`);
    }).pipe(Effect.provide(withLocks())),
  );

  it.effect('does not grant a waiter once a stop signal arrives, though the slot is free', () => {
    const signals = makeSignals();
    return Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');

      const waiter = yield* Effect.forkChild(acquire('b'));
      yield* TestClock.adjust('1 millis');
      expect((yield* statusOfVm).snapshot.line).toHaveLength(1);
      expect(yield* waitingLines).toHaveLength(1);

      yield* release('a');
      expect(signals.deliver('SIGTERM')).toBe(true);
      const stopped = yield* Fiber.join(waiter);
      expect(stopped).toMatchObject({ _tag: 'TimedOut', position: 1, holders: [] });

      const notGranted = yield* release('b').pipe(Effect.flip);
      expect(notGranted).toMatchObject({ _tag: 'NotHeldError' });
    }).pipe(Effect.provide(withLocks({ pollInterval: '10s', signals })));
  });

  it.effect('gives a session’s two waiting commands the same lease', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');

      const first = yield* Effect.forkChild(acquire('b'));
      const second = yield* Effect.forkChild(acquire('b'));
      yield* TestClock.adjust('1 millis');
      expect((yield* statusOfVm).snapshot.line).toHaveLength(1);
      expect(yield* waitingLines).toHaveLength(2);

      yield* release('a');
      yield* TestClock.adjust('10 millis');
      const both = [yield* Fiber.join(first), yield* Fiber.join(second)];
      const leases = both.map(acquired => (acquired._tag === 'Granted' ? acquired.lease.id : ''));
      expect(new Set(leases).size).toBe(1);
      expect(
        both.map(acquired => acquired._tag === 'Granted' && acquired.isReused).toSorted(),
      ).toEqual([false, true]);
    }).pipe(Effect.provide(withLocks())),
  );

  it.effect('gives up a fresh grant interrupted during up and frees the hook slot', () => {
    const hookStarted = Deferred.makeUnsafe<void>();
    const fakeProcesses = makeFakeProcesses({
      onHook: () => Deferred.succeed(hookStarted, undefined).pipe(Effect.andThen(Effect.never)),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      const fresh = yield* Effect.forkChild(acquire('a'));
      yield* Deferred.await(hookStarted);
      expect((yield* statusOfVm).snapshot.runningHook).toBe('up');

      yield* Fiber.interrupt(fresh);
      expect((yield* statusOfVm).snapshot.runningHook).toBeNull();
      const gone = yield* release('a').pipe(Effect.flip);
      expect(gone.message).toContain('was given up');
    }).pipe(
      Effect.provide(
        withLocks({ resources: { vm: { up: 'boot' } }, processes: fakeProcesses.service }),
      ),
    );
  });

  it.effect('keeps a held lease when acquiring it again is interrupted during up', () => {
    let calls = 0;
    const secondHookStarted = Deferred.makeUnsafe<void>();
    const fakeProcesses = makeFakeProcesses({
      onHook: () => {
        calls += 1;
        if (calls === 1) return Effect.succeed({ exit: 0, output: '' });
        return Deferred.succeed(secondHookStarted, undefined).pipe(Effect.andThen(Effect.never));
      },
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      const held = yield* acquire('a');
      if (held._tag !== 'Granted') throw new Error('a waited');

      const again = yield* Effect.forkChild(acquire('a'));
      yield* Deferred.await(secondHookStarted);
      expect((yield* statusOfVm).snapshot.runningHook).toBe('up');

      yield* Fiber.interrupt(again);
      expect((yield* statusOfVm).snapshot.runningHook).toBeNull();
      const released = yield* release('a');
      expect(released.lease.id).toBe(held.lease.id);
    }).pipe(
      Effect.provide(
        withLocks({ resources: { vm: { up: 'boot' } }, processes: fakeProcesses.service }),
      ),
    );
  });

  it.effect(
    'never lets a fresh-grant sibling revoke a lease another sibling reported, on up failure or interrupt',
    () => {
      let hookCalls = 0;
      const interruptedHookStarted = Deferred.makeUnsafe<void>();
      const fakeProcesses = makeFakeProcesses({
        onHook: () => {
          hookCalls += 1;
          if (hookCalls === 1 || hookCalls === 3) return Effect.succeed({ exit: 0, output: '' });
          if (hookCalls === 2) return Effect.succeed({ exit: 1, output: 'boot failed' });
          return Deferred.succeed(interruptedHookStarted, undefined).pipe(
            Effect.andThen(Effect.never),
          );
        },
      });
      return Effect.gen(function* () {
        yield* TestClock.setTime(TEST_NOW);
        const store = yield* Store;
        const { timings } = yield* Settings;

        // Failure case: `first` gets the fresh lease while `down` holds the hook slot; `second`
        // joins at +50ms so after `down` finishes at +120ms, `second` claims `up` at +150ms and
        // reports the lease before `first` wakes at +200ms and fails `up`.
        yield* store.transact(db =>
          claimHook(db, { resource: 'vm', hook: 'down', token: 'down-1', now: TEST_NOW, timings }),
        );
        const first = yield* Effect.forkChild(acquire('s'));
        yield* TestClock.adjust('50 millis');
        const second = yield* Effect.forkChild(acquire('s'));
        yield* TestClock.adjust('70 millis');
        yield* store.transact(db => finishHook(db, { resource: 'vm', token: 'down-1' }));

        yield* TestClock.adjust('30 millis');
        const reported = yield* Fiber.join(second);
        expect(reported).toMatchObject({ _tag: 'Granted', isReused: true });
        if (reported._tag !== 'Granted') throw new Error('second did not grant');

        yield* TestClock.adjust('50 millis');
        const failed = yield* Fiber.join(first).pipe(Effect.flip);
        expect(failed).toMatchObject({ _tag: 'UpFailedError', output: 'boot failed' });
        expect(failed.message).toContain(`Your lease ${reported.lease.id} is kept`);
        expect((yield* statusOfVm).snapshot.leases.map(({ id }) => id)).toEqual([
          reported.lease.id,
        ]);

        // Interrupt case: fresh-grant sibling interrupted during `up` after another reported it.
        yield* release('s');
        const roundTwoStart = TEST_NOW + 200;
        yield* store.transact(db =>
          claimHook(db, {
            resource: 'vm',
            hook: 'down',
            token: 'down-2',
            now: roundTwoStart,
            timings,
          }),
        );
        const freshSibling = yield* Effect.forkChild(acquire('s'));
        yield* TestClock.adjust('50 millis');
        const reportingSibling = yield* Effect.forkChild(acquire('s'));
        yield* TestClock.adjust('70 millis');
        yield* store.transact(db => finishHook(db, { resource: 'vm', token: 'down-2' }));

        yield* TestClock.adjust('30 millis');
        const reportedAgain = yield* Fiber.join(reportingSibling);
        if (reportedAgain._tag !== 'Granted') throw new Error('reportingSibling did not grant');

        yield* TestClock.adjust('50 millis');
        yield* Deferred.await(interruptedHookStarted);
        yield* Fiber.interrupt(freshSibling);
        expect((yield* release('s')).lease.id).toBe(reportedAgain.lease.id);
      }).pipe(
        Effect.provide(
          withLocks({
            resources: { vm: { up: 'boot', down: 'stop' } },
            pollInterval: '100ms',
            processes: fakeProcesses.service,
          }),
        ),
      );
    },
  );

  it.effect('undoes a fresh grant when up times out, and keeps a reported lease', () => {
    let nextOutcome: HookOutcome = { exit: 'timeout', output: 'hung waiting for vm' };
    const fakeProcesses = makeFakeProcesses({ onHook: () => Effect.succeed(nextOutcome) });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      const freshFailure = yield* acquire('a').pipe(Effect.flip);
      expect(freshFailure).toMatchObject({
        _tag: 'UpFailedError',
        output: 'hung waiting for vm',
      });
      expect(freshFailure.message).toContain('timed out after 30s, so the lease was undone');
      expect((yield* statusOfVm).snapshot.leases).toEqual([]);

      nextOutcome = { exit: 0, output: '' };
      const granted = yield* acquire('a');
      if (granted._tag !== 'Granted') throw new Error('a did not grant');

      nextOutcome = { exit: 'timeout', output: 'still hung' };
      const reusedFailure = yield* acquire('a').pipe(Effect.flip);
      expect(reusedFailure).toMatchObject({ _tag: 'UpFailedError', output: 'still hung' });
      expect(reusedFailure.message).toContain(
        `timed out after 30s. Your lease ${granted.lease.id} is kept`,
      );
      expect((yield* statusOfVm).snapshot.leases.map(({ id }) => id)).toEqual([granted.lease.id]);
    }).pipe(
      Effect.provide(
        withLocks({
          resources: { vm: { up: 'boot', upTimeout: '30s' } },
          processes: fakeProcesses.service,
        }),
      ),
    );
  });

  it.effect('fails a waiter whose place went stale mid-wait and repairs an owed down', () => {
    const fakeProcesses = makeFakeProcesses();
    return Effect.gen(function* () {
      yield* TestClock.setTime(TEST_NOW);
      yield* acquire('a');
      fakeProcesses.startedWatchers.length = 0;

      const waiter = yield* Effect.forkChild(acquire('b'));
      yield* TestClock.adjust('10 seconds');
      const error = yield* Fiber.join(waiter).pipe(Effect.flip);
      expect(error).toMatchObject({ _tag: 'TicketGoneError' });
      expect(error.message).toContain('was dropped');
      expect(fakeProcesses.startedWatchers).toEqual(['vm']);
    }).pipe(
      Effect.provide(
        withLocks({
          resources: { vm: { down: 'stop' } },
          pollInterval: '10s',
          staleAfter: '5s',
          processes: fakeProcesses.service,
        }),
      ),
    );
  });

  it.effect(
    'watcher stands by for staleMs behind another watcher, exiting if refreshed and taking over if stale',
    () => {
      let downRuns = 0;
      const fakeProcesses = makeFakeProcesses({
        onHook: () =>
          Effect.sync(() => {
            downRuns += 1;
            return { exit: 0, output: '' };
          }),
      });
      return Effect.gen(function* () {
        yield* TestClock.setTime(TEST_NOW);
        const locks = yield* Locks;
        const store = yield* Store;
        const settings = yield* Settings;
        const vmSettings = settings.resource('vm');

        yield* acquire('a');
        yield* release('a');
        yield* store.transact(db =>
          watchStep(db, {
            resource: vmSettings,
            pid: OTHER_WATCHER_PID,
            token: 'other-1',
            now: TEST_NOW,
            timings: settings.timings,
          }),
        );

        // First standby sees the other watcher refresh at +50ms, so it exits at +100ms.
        const firstStandby = yield* Effect.forkChild(locks.watch('vm'));
        yield* TestClock.adjust('50 millis');
        yield* store.transact(db => heartbeatWatcher(db, { resource: 'vm', now: TEST_NOW + 50 }));
        yield* TestClock.adjust('50 millis');
        yield* Fiber.join(firstStandby);
        expect(downRuns).toBe(0);

        // Second standby starts at +100ms while the other watcher has stopped refreshing; after
        // staleMs (+100ms -> +200ms) it takes over, runs down once, and exits.
        const secondStandby = yield* Effect.forkChild(locks.watch('vm'));
        yield* TestClock.adjust('100 millis');
        yield* Fiber.join(secondStandby);
        expect(downRuns).toBe(1);
      }).pipe(
        Effect.provide(
          withLocks({
            resources: { vm: { down: 'stop', idleAfter: '50ms' } },
            pollInterval: '10ms',
            staleAfter: '100ms',
            processes: fakeProcesses.service,
          }),
        ),
      );
    },
  );

  it.effect(
    'restarts a dead watcher pid once from status and skips while the replacement starts',
    () => {
      const fakeProcesses = makeFakeProcesses({ runningPids: new Set() });
      return Effect.gen(function* () {
        yield* TestClock.setTime(TEST_NOW);
        const store = yield* Store;
        const settings = yield* Settings;

        yield* acquire('a');
        yield* store.transact(db =>
          watchStep(db, {
            resource: settings.resource('vm'),
            pid: OTHER_WATCHER_PID,
            token: 'dead-watcher',
            now: TEST_NOW,
            timings: settings.timings,
          }),
        );
        yield* TestClock.adjust('10 millis');
        yield* release('a');
        fakeProcesses.startedWatchers.length = 0;

        yield* TestClock.adjust('10 millis');
        const firstLook = yield* statusOfVm;
        expect(firstLook.isWatcherRestarted).toBe(true);
        expect(firstLook.owedDown?.dueAt).toBe(TEST_NOW + 10 + 60_000);
        expect(fakeProcesses.startedWatchers).toEqual(['vm']);

        // Replacement watcher has been spawned but has not registered its pid yet.
        yield* TestClock.adjust('10 millis');
        const secondLook = yield* statusOfVm;
        expect(secondLook.isWatcherRestarted).toBe(false);
        expect(fakeProcesses.startedWatchers).toEqual(['vm']);
      }).pipe(
        Effect.provide(
          withLocks({
            resources: { vm: { down: 'stop', idleAfter: '1m' } },
            staleAfter: '1m',
            processes: fakeProcesses.service,
          }),
        ),
      );
    },
  );
});
