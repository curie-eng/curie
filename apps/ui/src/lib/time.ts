// The one place the console reads an API timestamp. The platform stores and
// emits UTC, but columns without a time zone reach the wire with no offset
// ("2027-01-01T00:33:10.799037"), and `new Date` reads that form as the
// browser's local time. The worker, the channel gateway and the CLI already read
// an offset-less value as UTC; the console does the same here.

const TIME_WITHOUT_OFFSET = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$/;

/** The instant an API timestamp names, or null when it is missing or unreadable. */
export function parseInstant(iso: string | null | undefined): Date | null {
  if (!iso) return null;
  const at = new Date(TIME_WITHOUT_OFFSET.test(iso) ? `${iso.replace(" ", "T")}Z` : iso);
  return Number.isNaN(at.getTime()) ? null : at;
}

/** Milliseconds since the epoch, for sorting and ages. NaN when unreadable. */
export function instantMs(iso: string | null | undefined): number {
  return parseInstant(iso)?.getTime() ?? NaN;
}

/** Date and time in the reader's zone. An unreadable value is shown as it came. */
export function formatWhen(iso: string | null | undefined): string {
  if (!iso) return "—";
  return parseInstant(iso)?.toLocaleString() ?? iso;
}

/** The date alone in the reader's zone. */
export function formatDay(iso: string | null | undefined): string {
  if (!iso) return "—";
  return parseInstant(iso)?.toLocaleDateString() ?? iso;
}

/** Compact age: "just now" under a minute, "3m ago", "2h ago", "5d ago", or "in 3h". */
export function relativeAge(iso: string | null | undefined, now: number = Date.now()): string {
  if (!iso) return "—";
  const then = instantMs(iso);
  if (Number.isNaN(then)) return iso;
  const secs = Math.abs(now - then) / 1000;
  if (secs < 60) return "just now";
  const label =
    secs < 3600 ? `${Math.floor(secs / 60)}m` : secs < 86400 ? `${Math.floor(secs / 3600)}h` : `${Math.floor(secs / 86400)}d`;
  return then > now ? `in ${label}` : `${label} ago`;
}
