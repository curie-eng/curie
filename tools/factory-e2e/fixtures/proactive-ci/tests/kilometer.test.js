import { expect, test } from 'vitest';
import { unitSymbol } from '../shared/units.js';

test('the shared kilometer symbol is km', () => {
  expect(unitSymbol('kilometer')).toBe('km');
});
