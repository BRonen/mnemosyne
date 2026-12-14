import { DurableObject } from "cloudflare:workers";
import { Schema } from "effect";
import { Limits, acquireAdmission, releaseAdmission } from "./query-engine/admission";

// A shared, durable permit pool. It stores no transcript data or job payloads.
// Jobs retain their own alarm/checkpoint while waiting for capacity.
export class AdmissionController extends DurableObject<Env> {
  async acquire(input: unknown) {
    const limits = Schema.decodeUnknownSync(Limits)({
      database: Number(this.env.DATABASE_CONCURRENCY),
      embedding: Number(this.env.EMBEDDING_CONCURRENCY),
      embeddingPerMinute: Number(this.env.EMBEDDING_REQUESTS_PER_MINUTE),
    });
    return acquireAdmission(this.ctx.storage, input, limits, Date.now);
  }
  async release(input: unknown) {
    await releaseAdmission(this.ctx.storage, input, Date.now);
  }
}
