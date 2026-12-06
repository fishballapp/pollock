import * as Option from 'effect/Option';
import * as Schema from 'effect/Schema';
import { describe, expect, it } from 'vitest';
import { DurationSchema, formatDuration, parseDuration } from './duration.ts';

describe('duration', () => {
  it.each([
    ['0s', 0],
    ['250ms', 250],
    ['90s', 90_000],
    ['1h30m', 5_400_000],
    ['1d2h3m4s5ms', 93_784_005],
  ])('parses %s as %i ms', (input, expectedMs) => {
    expect(parseDuration(input)).toEqual(Option.some(expectedMs));
  });

  it.each(['', '-5s', '10', '1.5s', '10w', '10m ', ' 10m', 'ms'])(
    'rejects malformed duration %j',
    input => {
      expect(parseDuration(input)).toEqual(Option.none());
    },
  );

  it.each([
    [-50, '0s'],
    [0, '0s'],
    [250, '250ms'],
    [90_500, '1m30s500ms'],
    [600_000, '10m'],
    [93_784_005, '1d2h3m4s5ms'],
  ])('formats %i ms as %s', (ms, expected) => {
    expect(formatDuration(ms)).toBe(expected);
  });

  it('round-trips normalized durations through DurationSchema', () => {
    const decode = Schema.decodeSync(DurationSchema);
    const encode = Schema.encodeSync(DurationSchema);
    expect(decode('1h30m')).toBe(5_400_000);
    expect(encode(5_400_000)).toBe('1h30m');
    expect(Option.isNone(Schema.decodeOption(DurationSchema)('soon'))).toBe(true);
  });
});
