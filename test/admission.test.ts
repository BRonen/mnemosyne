import { describe, expect, it, vi } from "vitest";
import { Effect, Schema } from "effect";
import {
  admit,
  admissionGate,
  AdmissionState,
  LEASE_MS,
  deferredAt,
  acquireAdmission,
  releaseAdmission,
  Limits,
} from "../src/server/query-engine/admission";
import { fixture } from "./fixture";
import { ServiceError } from "../src/server/query-engine/model";
import { MemoryStorage, testClock } from "./simulation";
const limits = { database: 2, embedding: 2, embeddingPerMinute: 3 };
const empty: typeof AdmissionState.Type = { leases: [], starts: [] };
const request = (id: string) => ({ resource: "embedding" as const, id });
describe("shared admission", () => {
  it.each(["x00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000001x"])(
    "rejects non-exact request IDs: %s",
    (id) => {
      expect(() =>
        acquireAdmission(new MemoryStorage(), { resource: "database", id }, limits, () => 0),
      ).toThrow();
    },
  );
  it.each([
    {},
    { ...limits, database: 0 },
    { ...limits, embedding: 65 },
    { ...limits, embeddingPerMinute: 3001 },
  ])("parses admission configuration before granting capacity: %j", (value) => {
    expect(() => Schema.decodeUnknownSync(Limits)(value)).toThrow();
  });
  it("rejects malformed persisted state and release messages before changing capacity", async () => {
    const storage = new MemoryStorage();
    const request = { resource: "database", id: "00000000-0000-4000-8000-000000000001" };
    expect(() => releaseAdmission(storage, { ...request, expiresAt: -1 }, () => 0)).toThrow();
    for (const value of [{}, { leases: [{}], starts: [] }]) {
      await storage.put("database", value);
      await expect(acquireAdmission(storage, request, limits, () => 0)).rejects.toThrow();
      expect(await storage.get("database")).toEqual(value);
    }
  });
  it("grants database capacity without recording or spending embedding rate budget", async () => {
    const storage = new MemoryStorage();
    const request = { resource: "database", id: "00000000-0000-4000-8000-000000000001" };
    const grant = await acquireAdmission(storage, request, limits, () => 10000);
    expect(grant).toEqual({ status: "granted", expiresAt: 70000, token: expect.any(String) });
    expect(await storage.get("database")).toEqual({
      leases: [
        {
          id: request.id,
          expiresAt: 70000,
          token: grant.status === "granted" ? grant.token : undefined,
        },
      ],
      starts: [],
    });
    const next = await acquireAdmission(
      storage,
      { ...request, id: "00000000-0000-4000-8000-000000000002" },
      limits,
      () => 10000,
    );
    expect(next.status).toBe("granted");
    const waiting = await acquireAdmission(
      storage,
      { ...request, id: "00000000-0000-4000-8000-000000000003" },
      limits,
      () => 10000,
    );
    expect(waiting).toEqual({ status: "waiting", retryAt: 11000 });
  });
  it("fences legacy releases by ID and expiration and prunes exact expiry boundaries", async () => {
    const storage = new MemoryStorage();
    const first = { id: "00000000-0000-4000-8000-000000000001", expiresAt: 120000 };
    const second = { id: "00000000-0000-4000-8000-000000000002", expiresAt: 120000 };
    await releaseAdmission(storage, { ...first, resource: "embedding" }, () => 100000);
    expect(await storage.get("embedding")).toBeUndefined();
    await storage.put("embedding", {
      leases: [first, second, { id: "expired", expiresAt: 100000 }],
      starts: [39999, 40000, 40001],
    });
    await releaseAdmission(
      storage,
      { ...first, resource: "embedding", expiresAt: 119999 },
      () => 100000,
    );
    expect(await storage.get("embedding")).toEqual({ leases: [first, second], starts: [40001] });
    await releaseAdmission(storage, { ...first, resource: "embedding" }, () => 100000);
    expect(await storage.get("embedding")).toEqual({ leases: [second], starts: [40001] });
  });
  it.each([25999, 26000])(
    "requires enough remaining lease time before starting work: %i ms",
    async (remaining) => {
      testClock(10000);

      const stub = {
        acquire: async () => ({
          status: "granted",
          expiresAt: 10000 + remaining,
          token: "token",
        }),
        release: vi.fn(async () => undefined),
      };
      const gate = admissionGate({ getByName: () => stub } as unknown as Env["ADMISSION"]);
      const work = vi.fn(async () => "done");
      if (remaining < 26000) {
        await expect(gate("database", work)).rejects.toMatchObject({ retryAt: 11000 });
        expect(work).not.toHaveBeenCalled();
      } else expect(await gate("database", work)).toBe("done");
      expect(stub.release).toHaveBeenCalledTimes(1);
    },
  );
  it.each([
    undefined,
    null,
    false,
    1,
    "busy",
    {},
    { retryAt: "1000" },
    { retryAt: NaN },
    { retryAt: Infinity },
  ])("does not treat an invalid capacity hint as a scheduled retry: %j", (cause) =>
    expect(deferredAt(cause)).toBeUndefined(),
  );
  it.each([0, 12345])("preserves a finite capacity retry time: %s", (retryAt) => {
    expect(deferredAt(Object.assign(new Error("busy"), { retryAt }))).toBe(retryAt);
  });
  it("defers occupied capacity without starting work or releasing an unowned permit", async () => {
    const random = vi.spyOn(Math, "random").mockReturnValue(0.5);
    try {
      const stub = {
        acquire: async () => ({ status: "waiting", retryAt: 10000 }),
        release: vi.fn(),
      };
      const getByName = vi.fn(() => stub);
      const work = vi.fn(async () => "result");
      const gate = admissionGate({ getByName } as unknown as Env["ADMISSION"]);
      await expect(gate("embedding", work)).rejects.toMatchObject({ retryAt: 10125 });
      expect(getByName).toHaveBeenCalledWith("shared-v1");
      expect(work).not.toHaveBeenCalled();
      expect(stub.release).not.toHaveBeenCalled();
    } finally {
      random.mockRestore();
    }
  });
  it("releases the acquired fencing token on failure and clears the abort timer", async () => {
    vi.useFakeTimers();
    try {
      const expiresAt = Date.now() + 60_000;
      const release = vi.fn(async () => undefined);
      const stub = {
        acquire: async () => ({ status: "granted", expiresAt, token: "owned-token" }),
        release,
      };
      const gate = admissionGate({ getByName: () => stub } as unknown as Env["ADMISSION"]);
      const error = new Error("database failed");
      let signal: AbortSignal | undefined;
      await expect(
        gate("database", async (value) => {
          signal = value;
          throw error;
        }),
      ).rejects.toBe(error);
      expect(release).toHaveBeenCalledWith({
        resource: "database",
        id: expect.any(String),
        expiresAt,
        token: "owned-token",
      });
      await vi.advanceTimersByTimeAsync(60_000);
      expect(signal?.aborted).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });
  it("caps concurrency, deduplicates acquisition and recovers expired permits", () => {
    const first = admit(empty, request("one"), limits, 1000);
    const replay = admit(first.state, request("one"), limits, 1001);
    expect(replay.state.starts).toEqual([1000]);
    const second = admit(replay.state, request("two"), limits, 1002);
    expect(admit(second.state, request("three"), limits, 1003).decision.status).toBe("waiting");
    expect(admit(second.state, request("three"), limits, 1003 + LEASE_MS).decision.status).toBe(
      "granted",
    );
  });
  it("uses a rolling minute and releasing a permit does not refund rate budget", () => {
    let state = empty;
    for (let i = 0; i < 3; i++) {
      state = admit(state, request(String(i)), limits, 59_900 + i).state;
      state = { ...state, leases: [] };
    }
    expect(admit(state, request("four"), limits, 60_001).decision).toEqual({
      status: "waiting",
      retryAt: 119_900,
    });
    expect(admit(state, request("four"), limits, 119_900).decision.status).toBe("granted");
  });
  it("keeps prepared payloads and does not exhaust retries while capacity is occupied", async () => {
    const f = fixture();
    const uploaded = await f.upload("A transcript waiting for capacity.");
    f.upsert.mockReturnValue(
      Effect.fail(ServiceError({ operation: "Admission.capacity", retryAt: Date.now() + 1000 })),
    );
    for (let i = 0; i < 12; i++) {
      f.retryPending();
      await f.poll();
    }
    const batch = f.batchFor(uploaded.id)!;
    expect(batch.state).toBe("pending");
    expect(batch.attempts).toBe(0);
    expect(batch.payload).not.toBeNull();
    expect(f.embed).toHaveBeenCalledTimes(1);
  });
  it("aborts overdue operations but holds the permit until the underlying work settles", async () => {
    vi.useFakeTimers();
    try {
      const expiresAt = Date.now() + LEASE_MS;
      const release = vi.fn(async () => undefined);
      const stub = {
        acquire: vi.fn(async () => ({ status: "granted", expiresAt })),
        release,
      };
      const gate = admissionGate({ getByName: () => stub } as unknown as Env["ADMISSION"]);
      let signal: AbortSignal | undefined;
      let finish!: () => void;
      const work = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const pending = gate("database", (abortSignal) => {
        signal = abortSignal;
        return work;
      });
      await vi.advanceTimersByTimeAsync(24_999);
      expect(signal?.aborted).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      expect(signal?.aborted).toBe(true);
      expect(release).not.toHaveBeenCalled();
      finish();
      await pending;
      expect(release).toHaveBeenCalledWith({
        resource: "database",
        id: expect.any(String),
        expiresAt,
      });
    } finally {
      vi.useRealTimers();
    }
  });
  it("does not start work with an almost-expired permit and tolerates a lost release", async () => {
    const release = vi.fn(async () => {
      throw new Error("Lost release acknowledgement");
    });
    const stub = {
      acquire: async () => ({ status: "granted", expiresAt: Date.now() + 1000 }),
      release,
    };
    const gate = admissionGate({ getByName: () => stub } as unknown as Env["ADMISSION"]);
    const work = vi.fn(async () => undefined);
    await expect(gate("embedding", work)).rejects.toMatchObject({ retryAt: expect.any(Number) });
    expect(work).not.toHaveBeenCalled();
    expect(release).toHaveBeenCalledTimes(1);
  });
});
