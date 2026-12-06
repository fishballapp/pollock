import { describe, expect, it } from '@effect/vitest';
import * as Cause from 'effect/Cause';
import * as Effect from 'effect/Effect';
import * as Exit from 'effect/Exit';
import * as Fiber from 'effect/Fiber';
import * as TestClock from 'effect/testing/TestClock';
import { onTestFinished } from 'vitest';
import { inTransaction, isBusy, openDatabase, whileBusy } from './store.ts';

/** What node:sqlite throws for "database is locked". */
const busyError = () => Object.assign(new Error('database is locked'), { errcode: 5 });

describe('store', () => {
  it('reads SQLITE_BUSY and SQLITE_LOCKED, extended codes included, as busy', () => {
    expect([5, 6, 261, 517].map(errcode => isBusy({ errcode }))).toEqual([true, true, true, true]);
    expect([1, 11, 19].map(errcode => isBusy({ errcode }))).toEqual([false, false, false]);
    expect(isBusy(new Error('database is locked'))).toBe(false);
  });

  it.effect('retries a busy step every 25ms until it succeeds', () =>
    Effect.gen(function* () {
      let attempts = 0;
      const fiber = yield* Effect.forkChild(
        whileBusy(() => {
          attempts += 1;
          if (attempts < 3) throw busyError();
          return 'done';
        }),
      );

      yield* TestClock.adjust(0);
      expect(attempts).toBe(1);
      yield* TestClock.adjust('25 millis');
      expect(attempts).toBe(2);
      yield* TestClock.adjust('25 millis');
      const result = yield* Fiber.join(fiber);
      expect({ result, attempts }).toEqual({ result: 'done', attempts: 3 });
    }),
  );

  it.effect('dies with the busy error once the 10s retry budget is exhausted', () =>
    Effect.gen(function* () {
      const failure = busyError();
      let attempts = 0;
      const fiber = yield* Effect.forkChild(
        Effect.exit(
          whileBusy(() => {
            attempts += 1;
            throw failure;
          }),
        ),
      );

      yield* TestClock.adjust('10 seconds');
      const exit = yield* Fiber.join(fiber);
      expect(Exit.isFailure(exit)).toBe(true);
      if (Exit.isFailure(exit)) {
        expect(Cause.squash(exit.cause)).toBe(failure);
      }
      expect(attempts).toBe(401);
    }),
  );

  it.effect('dies immediately with the original error on non-busy failures', () =>
    Effect.gen(function* () {
      const constraintFailure = Object.assign(new Error('constraint failed'), { errcode: 19 });
      let attempts = 0;
      const exit = yield* Effect.exit(
        whileBusy(() => {
          attempts += 1;
          throw constraintFailure;
        }),
      );
      expect(Exit.isFailure(exit)).toBe(true);
      if (Exit.isFailure(exit)) {
        expect(Cause.squash(exit.cause)).toBe(constraintFailure);
      }
      expect(attempts).toBe(1);
    }),
  );

  it('rolls back partial writes when a transaction body throws', () => {
    const db = openDatabase(':memory:');
    onTestFinished(() => db.close());

    expect(() =>
      inTransaction(db, connection => {
        connection
          .prepare(
            `INSERT INTO lease (id, resource, session, note, acquired_at)
             VALUES ('lease-1', 'vm', 'alpha', NULL, 100)`,
          )
          .run();
        throw new Error('boom mid-transaction');
      }),
    ).toThrow('boom mid-transaction');

    const remaining = inTransaction(db, connection =>
      connection.prepare('SELECT id FROM lease').all(),
    );
    expect(remaining).toEqual([]);
  });
});
