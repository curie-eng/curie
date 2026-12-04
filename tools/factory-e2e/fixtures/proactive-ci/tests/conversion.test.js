import { expect, test } from 'vitest';
import { convertCentimetersToMeters, describeMeters } from '../src/conversion.js';

test('one hundred centimeters is one meter', () => {
  expect(convertCentimetersToMeters(100)).toBe(1);
});

test('the shared meter symbol is m', () => {
  expect(describeMeters(1)).toBe('1 m');
});
