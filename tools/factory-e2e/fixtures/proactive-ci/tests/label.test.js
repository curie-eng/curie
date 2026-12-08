import { expect, test } from 'vitest';
import { label } from '../label.js';

test('the fixture label names the converter', () => {
  expect(label).toBe('Unit converter');
});
