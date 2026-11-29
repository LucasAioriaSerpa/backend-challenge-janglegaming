import { describe, expect, it } from "bun:test";
import { findFreePort, waitUntil } from "../helpers/concurrency-test-helpers";

describe("Concurrency Test Helpers (Determinism & Polling)", () => {
  it("waitUntil resolves as soon as predicate becomes truthy without fixed sleeps", async () => {
    let attempts = 0;

    const value = await waitUntil(
      async () => {
        attempts += 1;
        return attempts >= 3 ? `ready-${attempts}` : false;
      },
      {
        timeoutMs: 1_000,
        intervalMs: 5,
        description: "counter to reach 3",
      },
    );

    expect(value).toBe("ready-3");
    expect(attempts).toBe(3);
  });

  it("waitUntil rejects with descriptive error and last predicate error on timeout", async () => {
    await expect(
      waitUntil(
        async () => {
          throw new Error("dependency still warming up");
        },
        {
          timeoutMs: 40,
          intervalMs: 10,
          description: "unready probe",
        },
      ),
    ).rejects.toThrow(
      "Timed out after 40ms waiting for: unready probe (last error: dependency still warming up)",
    );
  });

  it("findFreePort allocates a valid ephemeral port", async () => {
    const port = await findFreePort();
    expect(Number.isInteger(port)).toBe(true);
    expect(port).toBeGreaterThan(0);
    expect(port).toBeLessThan(65_536);
  });
});
