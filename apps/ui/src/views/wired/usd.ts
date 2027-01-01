// Dollars and cents from the API's decimal string; empty when it is not one.
export function usd(value: string | number | null | undefined): string {
  if (value == null) return "";
  const raw = typeof value === "number" ? String(value) : value.trim();
  if (!/^-?\d+(?:\.\d+)?$/.test(raw)) return "";
  const negative = raw.startsWith("-");
  const unsigned = negative ? raw.slice(1) : raw;
  const [whole, fraction = ""] = unsigned.split(".");
  const cents = (fraction + "00").slice(0, 2);
  let scaled = BigInt(whole) * BigInt(100) + BigInt(cents);
  // The API rounds with decimal ROUND_HALF_UP; match it instead of binary floats.
  if (fraction.length > 2 && Number(fraction[2]) >= 5) scaled += BigInt(1);
  const digits = scaled.toString().padStart(3, "0");
  const integer = digits.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${negative ? "-$" : "$"}${integer}.${digits.slice(-2)}`;
}
