import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { formatDay, formatWhen, parseInstant, relativeAge } from "./time";

// The API sends some instants with no offset (a naive UTC column) and the rest
// with one. Run in a zone that is not UTC, or a local-time misread would pass.
const zone = process.env.TZ;
beforeAll(() => {
  process.env.TZ = "America/Los_Angeles";
  expect(new Date("2027-01-01T00:00:00Z").getTimezoneOffset()).toBe(480);
});
afterAll(() => {
  if (zone === undefined) delete process.env.TZ;
  else process.env.TZ = zone;
});

describe("parseInstant", () => {
  it.each([
    "2027-01-01T00:33:10.799037",
    "2027-01-01 00:33:10.799037",
    "2027-01-01T00:33:10.799037Z",
    "2027-01-01T00:33:10.799037+00:00",
    "2026-12-31T16:33:10.799-08:00",
  ])("reads %s as the same instant", (iso) => {
    expect(parseInstant(iso)?.toISOString()).toBe("2027-01-01T00:33:10.799Z");
  });

  it.each([null, undefined, "", "not a date"])("answers null for %s", (iso) => {
    expect(parseInstant(iso)).toBeNull();
  });
});

describe("the displayed forms", () => {
  it("shows an offset-less UTC instant in the reader's own zone", () => {
    const expected = new Date("2027-01-01T00:33:10Z").toLocaleString();
    expect(expected).toContain("2026");
    expect(formatWhen("2027-01-01T00:33:10")).toBe(expected);
    expect(formatDay("2027-01-01T00:33:10")).toBe(new Date("2027-01-01T00:33:10Z").toLocaleDateString());
  });

  it("keeps an unreadable value visible and a missing one a dash", () => {
    expect(formatWhen("soon")).toBe("soon");
    expect(formatWhen(null)).toBe("—");
  });

  it("ages an offset-less instant from UTC, and words the future as such", () => {
    const now = Date.parse("2027-01-01T00:35:10Z");
    expect(relativeAge("2027-01-01T00:33:10", now)).toBe("2m ago");
    expect(relativeAge("2027-01-01T00:35:00", now)).toBe("just now");
    expect(relativeAge("2027-01-01T03:35:10", now)).toBe("in 3h");
    expect(relativeAge("2026-12-29T00:35:10", now)).toBe("3d ago");
  });
});
