import { Effect, Schema } from "effect";
import { describe, expect, it } from "vitest";
import { ResumeResponse } from "../src/shared/api-schemas";
import { fixture } from "./fixture";
import { ServiceError } from "../src/server/query-engine/model";

describe("adopting existing transcript jobs", () => {
  it("registers bounded pages, safely repeats them, and wakes existing uploads", async () => {
    const f = fixture();
    const jobs = await Promise.all(
      Array.from({ length: 23 }, (_, i) => f.upload(`Post-mortem ${i}.`)),
    );
    f.watches.clear();
    f.watch.mockClear();
    const first = Schema.decodeUnknownSync(ResumeResponse)(
      await (await f.send("/indexing/resume", {})).json(),
    );
    expect(first).toMatchObject({ scheduled: 20, complete: false, cursor: expect.any(String) });
    expect(f.watches.size).toBe(20);
    expect(await (await f.send("/indexing/resume", {})).json()).toEqual(first);
    expect(f.watches.size).toBe(20);
    const last = await (await f.send("/indexing/resume", { cursor: first.cursor })).json();
    expect(last).toEqual({ scheduled: 3, cursor: null, complete: true });
    expect([...f.watches.keys()].sort()).toEqual(jobs.map((job) => job.id).sort());
    await f.poll();
    expect(f.indexed.size).toBe(23);
  });

  it("allows a failed page to be replayed without losing jobs", async () => {
    const f = fixture();
    await f.upload("An adoption failure must not lose the transcript.");
    f.watches.clear();
    f.watch.mockReturnValueOnce(
      Effect.fail(ServiceError({ operation: "TranscriptProcessor.watch" })),
    );
    expect((await f.send("/indexing/resume", {})).status).toBe(502);
    expect(await (await f.send("/indexing/resume", {})).json()).toEqual({
      scheduled: 1,
      cursor: null,
      complete: true,
    });
    await f.poll();
    expect(f.indexed.size).toBe(1);
  });

  it("requires authentication and parses the bounded cursor", async () => {
    const f = fixture();
    expect((await f.send("/indexing/resume", {}, "Bearer wrong")).status).toBe(401);
    expect((await f.send("/indexing/resume", { cursor: 7 })).status).toBe(400);
    expect((await f.send("/indexing/resume", { cursor: "" })).status).toBe(400);
    expect((await f.send("/indexing/resume", { cursor: "x".repeat(4097) })).status).toBe(400);
    expect(f.watch).not.toHaveBeenCalled();
  });
});
