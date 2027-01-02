import { describe, expect, it } from "vitest";
import { ApiError } from "../api/client";
import { errorText, observabilityErrorText } from "./errors";

// The API's own sentence when LANGFUSE_HOST is empty (curie_api/langfuse.py).
const DISABLED =
  "Observability (Langfuse) is disabled on this deployment; start with --observability to enable traces, global metrics, and the eval matrix.";

describe("errorText", () => {
  it("never shows the error's class name", () => {
    expect(errorText(new ApiError(500, "boom"))).toBe("boom");
    expect(errorText(new Error("boom"))).toBe("boom");
    expect(errorText("boom")).toBe("boom");
  });
});

describe("observabilityErrorText", () => {
  it("says the optional stack is off and who can turn it on", () => {
    expect(observabilityErrorText(new ApiError(503, DISABLED), "cost history")).toBe(
      "This Curie installation runs without its optional observability stack, so there is no cost history to show. Ask the person who runs Curie to turn it on.",
    );
  });

  it("tells an organization sign-in how to see it", () => {
    expect(
      observabilityErrorText(new ApiError(403, "principal sessions are not permitted on this route"), "run history"),
    ).toBe(
      "Signing in with your organization does not give access to run history yet. For access, sign out and sign in with a one-time code from the Curie CLI.",
    );
  });

  it("keeps any other failure's own words, including another 503 or 403", () => {
    expect(observabilityErrorText(new ApiError(503, "history exceeds the read bound"), "eval results")).toBe(
      "Could not load eval results: history exceeds the read bound",
    );
    expect(observabilityErrorText(new ApiError(403, "forbidden"), "eval results")).toBe(
      "Could not load eval results: forbidden",
    );
  });
});
