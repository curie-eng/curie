import { unitSymbol } from '../shared/units.js';

export function convertCentimetersToMeters(centimeters) {
  return centimeters / 10;
}

export function describeMeters(meters) {
  return `${meters} ${unitSymbol('meter')}`;
}
