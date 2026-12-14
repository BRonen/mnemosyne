import { Schema } from "effect";
import type { ActorStorage } from "./state";

export const Resource = Schema.Literals(["database", "embedding"]);
export type Resource = typeof Resource.Type;
const Time = Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0));
export const Request = Schema.Struct({
  resource: Resource,
  id: Schema.String.check(Schema.isPattern(/^[a-f0-9-]{36}$/)),
});
// Optional only for leases persisted before fencing tokens were introduced.
const Token = Schema.optionalKey(Schema.String.check(Schema.isMinLength(1)));
export const Release = Schema.Struct({ ...Request.fields, expiresAt: Time, token: Token });
export const Decision = Schema.Union([
  Schema.Struct({ status: Schema.Literal("granted"), expiresAt: Time, token: Token }),
  Schema.Struct({ status: Schema.Literal("waiting"), retryAt: Time }),
]).pipe(Schema.toTaggedUnion("status"));
export const AdmissionState = Schema.Struct({
  leases: Schema.Array(Schema.Struct({ id: Schema.String, expiresAt: Time, token: Token })),
  starts: Schema.Array(Time),
});
export const Limits = Schema.Struct({
  database: Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 128 })),
  embedding: Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 64 })),
  embeddingPerMinute: Schema.Number.check(
    Schema.isInt(),
    Schema.isBetween({ minimum: 1, maximum: 3000 }),
  ),
});
export const LEASE_MS = 60_000;
export const OPERATION_MS = 25_000;
export const admit = (
  state: typeof AdmissionState.Type,
  request: typeof Request.Type,
  limits: typeof Limits.Type,
  now: number,
  freshToken: () => string = () => crypto.randomUUID(),
) => {
  const leases = state.leases.filter((lease) => lease.expiresAt > now);
  const starts = state.starts.filter((start) => start > now - 60_000);
  const previous = leases.find((lease) => lease.id === request.id);
  if (previous)
    return {
      state: { leases, starts },
      decision: Decision.cases.granted.make({
        status: "granted",
        expiresAt: previous.expiresAt,
        ...(previous.token === undefined ? {} : { token: previous.token }),
      }),
    };
  const rateLimited =
    request.resource === "embedding" && starts.length >= limits.embeddingPerMinute;
  if (leases.length >= limits[request.resource] || rateLimited)
    return {
      state: { leases, starts },
      decision: Decision.cases.waiting.make({
        status: "waiting",
        retryAt: rateLimited ? starts[0]! + 60_000 : now + 1000,
      }),
    };
  const expiresAt = now + LEASE_MS;
  const token = freshToken();
  return {
    state: {
      leases: [...leases, { id: request.id, expiresAt, token }],
      starts: request.resource === "embedding" ? [...starts, now] : [],
    },
    decision: Decision.cases.granted.make({ status: "granted", expiresAt, token }),
  };
};
// Keep transaction boundaries shared by the DO and deterministic simulations.
export const acquireAdmission = (
  storage: Pick<ActorStorage, "transaction">,
  input: unknown,
  limits: typeof Limits.Type,
  now: () => number,
  freshToken: () => string = () => crypto.randomUUID(),
) => {
  const request = Schema.decodeUnknownSync(Request)(input);
  return storage.transaction(async (tx) => {
    const previous = await tx.get(request.resource);
    const state =
      previous === undefined
        ? { leases: [], starts: [] }
        : Schema.decodeUnknownSync(AdmissionState)(previous);
    const next = admit(state, request, limits, now(), freshToken);
    await tx.put(request.resource, next.state);
    return next.decision;
  });
};
export const releaseAdmission = (
  storage: Pick<ActorStorage, "transaction">,
  input: unknown,
  now: () => number,
) => {
  const request = Schema.decodeUnknownSync(Release)(input);
  return storage.transaction(async (tx) => {
    const previous = await tx.get(request.resource);
    if (previous === undefined) return;
    const state = Schema.decodeUnknownSync(AdmissionState)(previous);
    const time = now();
    await tx.put(request.resource, {
      leases: state.leases.filter(
        (lease) =>
          (lease.id !== request.id ||
            lease.expiresAt !== request.expiresAt ||
            lease.token !== request.token) &&
          lease.expiresAt > time,
      ),
      starts: state.starts.filter((start) => start > time - 60_000),
    });
  });
};

export const deferredAt = (cause: unknown): number | undefined =>
  cause &&
  typeof cause === "object" &&
  "retryAt" in cause &&
  typeof cause.retryAt === "number" &&
  Number.isFinite(cause.retryAt)
    ? cause.retryAt
    : undefined;
export type Gate = <A>(resource: Resource, work: (signal: AbortSignal) => Promise<A>) => Promise<A>;
export const admissionGate =
  (namespace: Env["ADMISSION"]): Gate =>
  async (resource, work) => {
    const request = { resource, id: crypto.randomUUID() };
    const stub = namespace.getByName("shared-v1");
    const decision = Schema.decodeUnknownSync(Decision)(await stub.acquire(request));
    if (decision.status === "waiting")
      throw Object.assign(new Error("Shared capacity is occupied"), {
        retryAt: decision.retryAt + Math.floor(Math.random() * 250),
      });
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), OPERATION_MS);
    try {
      if (decision.expiresAt - Date.now() < OPERATION_MS + 1000)
        throw Object.assign(new Error("Permit expired before work started"), {
          retryAt: Date.now() + 1000,
        });
      return await work(controller.signal);
    } finally {
      clearTimeout(timeout);
      // An ambiguous release never gives capacity to a stale token; a lost release
      // expires. Keep the permit until the underlying operation actually settles.
      await stub
        .release({
          ...request,
          expiresAt: decision.expiresAt,
          ...(decision.token === undefined ? {} : { token: decision.token }),
        })
        .catch(() => undefined);
    }
  };
