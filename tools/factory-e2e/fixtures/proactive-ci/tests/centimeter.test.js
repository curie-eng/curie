import { expect, test } from 'vitest';
import { unitSymbol } from '../shared/units.js';

test('the shared centimeter symbol is cm', () => {
  expect(unitSymbol('centimeter')).toBe('cm');
});
