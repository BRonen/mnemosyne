import { createHash } from "node:crypto";
import { vi, expect, onTestFinished } from "vitest";
import { Effect } from "effect";
import {
  localDeletionState,
  localOutbox,
  type ActorRecords,
  type ActorStorage,
} from "../src/server/query-engine/state";

// Store values by copy, isolate transactions and publish their writes together.
// Hooks surround commit, not individual writes inside a transaction.
export class MemoryStorage implements ActorStorage {
  values = new Map<string, unknown>();
  private tail: Promise<void> = Promise.resolve();
  constructor(
    readonly boundary: <T>(label: string, commit: () => Promise<T>) => Promise<T> = async (
      _label,
      commit,
    ) => commit(),
  ) {}
  private records(values: Map<string, unknown>): ActorRecords {
    return {
      get: async <T>(key: string) => structuredClone(values.get(key)) as T | undefined,
      put: async (key: string | Record<string, unknown>, value?: unknown) => {
        for (const [name, entry] of typeof key === "string"
          ? [[key, value] as const]
          : Object.entries(key))
          values.set(name, structuredClone(entry));
      },
      delete: (async (key: string | string[]) =>
        typeof key === "string"
          ? values.delete(key)
          : key.reduce((n, k) => n + Number(values.delete(k)), 0)) as ActorRecords["delete"],
      list: async <T>(options: { prefix?: string; startAfter?: string; limit?: number } = {}) =>
        new Map(
          [...values]
            .filter(
              ([key]) => key.startsWith(options.prefix ?? "") && key > (options.startAfter ?? ""),
            )
            .sort(([a], [b]) => a.localeCompare(b))
            .slice(0, options.limit)
            .map(([key, value]) => [key, structuredClone(value) as T]),
        ),
    };
  }
  get<T = unknown>(key: string) {
    return this.records(this.values).get<T>(key);
  }
  put<T>(key: string, value: T): Promise<void>;
  put(entries: Record<string, unknown>): Promise<void>;
  put(key: string | Record<string, unknown>, value?: unknown) {
    return this.boundary("DO.put", async () => {
      if (typeof key === "string") await this.records(this.values).put(key, value);
      else await this.records(this.values).put(key);
    });
  }
  delete(key: string): Promise<boolean>;
  delete(keys: string[]): Promise<number>;
  delete(key: string | string[]): Promise<boolean | number> {
    return this.boundary("DO.delete", async () =>
      typeof key === "string"
        ? this.records(this.values).delete(key)
        : this.records(this.values).delete(key),
    );
  }
  list<T = unknown>(options?: { prefix?: string; startAfter?: string; limit?: number }) {
    return this.records(this.values).list<T>(options);
  }
  transaction<T>(run: (tx: ActorRecords) => Promise<T>) {
    return this.boundary("DO.transaction", async () => {
      const previous = this.tail;
      let unlock!: () => void;
      this.tail = new Promise<void>((resolve) => {
        unlock = resolve;
      });
      await previous;
      try {
        const draft = structuredClone(this.values);
        const result = await run(this.records(draft));
        this.values = draft;
        return result;
      } finally {
        unlock();
      }
    });
  }
  restart() {
    this.values = structuredClone(this.values);
  }
}

export const simulationOptions = (seed: number, numRuns: number) => ({
  seed: process.env.FC_SEED === undefined ? seed : Number(process.env.FC_SEED),
  numRuns: process.env.FC_RUNS === undefined ? numRuns : Number(process.env.FC_RUNS),
  ...(process.env.FC_PATH ? { path: process.env.FC_PATH } : {}),
});

// Use the real persistence services; expose their storage and external effects
// so each test can inject failures and assert the exact durable outcome.
export const actorFixture = () => {
  const storage = new MemoryStorage();
  const fence = vi.fn(async (_id: string) => undefined);
  const put = vi.fn(async (_key: string, _value: string) => undefined);
  return {
    storage,
    fence,
    put,
    lifecycle: localDeletionState(storage, fence),
    outbox: localOutbox(storage, { put }),
  };
};

export const expectFailure = async <A, E>(program: Effect.Effect<A, E>, expected: Partial<E>) => {
  expect(await Effect.runPromise(program.pipe(Effect.flip))).toMatchObject(expected);
};

export const expectRejectedWrite = async <A, E>(
  storage: MemoryStorage,
  program: Effect.Effect<A, E>,
  expected: Partial<E>,
) => {
  const before = structuredClone(storage.values);
  await expectFailure(program, expected);
  expect(storage.values).toEqual(before);
};

// Restore even when an assertion fails, without repeating try/finally in tests.
export const testClock = (initial = 10000) => {
  let now = initial;
  const spy = vi.spyOn(Date, "now").mockImplementation(() => now);
  onTestFinished(() => spy.mockRestore());
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
  };
};

export const deterministicRuntime = () => {
  let now = 1_800_000_000_000;
  let counter = 0;
  const mocks = [
    vi.spyOn(Date, "now").mockImplementation(() => now),
    vi.spyOn(Math, "random").mockReturnValue(0.25),
    vi
      .spyOn(crypto, "randomUUID")
      .mockImplementation(
        () => `00000000-0000-4000-8000-${(++counter).toString(16).padStart(12, "0")}`,
      ),
    // The production hashing algorithm is unchanged; remove WebCrypto's worker
    // thread scheduling from the simulation's completion order.
    vi.spyOn(crypto.subtle, "digest").mockImplementation(async (algorithm, data) => {
      expect(typeof algorithm === "string" ? algorithm : algorithm.name).toBe("SHA-256");
      const bytes = ArrayBuffer.isView(data)
        ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
        : new Uint8Array(data);
      return Uint8Array.from(createHash("sha256").update(bytes).digest()).buffer;
    }),
  ];
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
    restore: () => mocks.forEach((mock) => mock.mockRestore()),
  };
};
