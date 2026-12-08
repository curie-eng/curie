import { expect, test } from 'vitest';
import { describeMeters } from '../src/conversion.js';

test('the shared meter symbol is m', () => {
  expect(describeMeters(1)).toBe('1 m');
});
