import { createHash } from "node:crypto";
import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { fixture, token } from "./fixture";
import { jobKey } from "../src/server/query-engine/transcripts";
import { ServiceError } from "../src/server/query-engine/model";

const create = async (f: ReturnType<typeof fixture>, bytes: string | Uint8Array = "abc") => {
  const sizeBytes = typeof bytes === "string" ? Buffer.byteLength(bytes) : bytes.length;
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  const response = await f.send("/uploads", { source: "conversation", sizeBytes, sha256 });
  expect(response.status).toBe(201);
  return (await response.json()) as {
    transcriptId: string;
    objectKey: string;
    uploadPath: string;
    expiresAt: number;
    method: string;
    status: string;
    alreadyUploaded: boolean;
  };
};

const request = (
  path: string,
  body: BodyInit | null = "abc",
  headers: Record<string, string> = {},
  method = "PUT",
) =>
  new Request(`https://example.com${path}`, {
    method,
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "text/plain; charset=utf-8",
      ...headers,
    },
    body,
  });

describe("authenticated transcript uploads", () => {
  it("shares a hash identity across source names and retains the first metadata", async () => {
    const f = fixture();
    const first = await create(f);
    expect(first.transcriptId).toBe(createHash("sha256").update("abc").digest("hex"));
    expect((await f.run(request(first.uploadPath))).status).toBe(201);
    await f.poll();
    const repeated = await (
      await f.send("/uploads", { sha256: first.transcriptId, source: "another name", sizeBytes: 3 })
    ).json();
    expect(repeated).toMatchObject({
      transcriptId: first.transcriptId,
      alreadyUploaded: true,
      status: "submitted",
    });
    expect(f.json(jobKey(first.transcriptId)).source).toBe("conversation");
    expect(f.indexed.size).toBe(1);
  });

  it("does not allow a deleted hash to create a new lifecycle", async () => {
    const f = fixture();
    const first = await create(f);
    const deleted = await f.run(
      new Request(`https://example.com/uploads/${first.transcriptId}`, {
        method: "DELETE",
        headers: { Authorization: `Bearer ${token}` },
      }),
    );
    expect(deleted.status).toBe(202);
    expect(
      (await f.send("/uploads", { sha256: first.transcriptId, source: "new name", sizeBytes: 3 }))
        .status,
    ).toBe(409);
    expect((await f.run(request(first.uploadPath))).status).toBe(409);
  });

  it("rejects equal-length content with the wrong hash and accepts a corrected retry", async () => {
    const f = fixture();
    const upload = await create(f);
    expect((await f.run(request(upload.uploadPath, "xyz"))).status).toBe(400);
    expect(f.objects.has(upload.objectKey)).toBe(false);
    expect((await f.run(request(upload.uploadPath, "abc"))).status).toBe(201);
  });

  it("persists a watch before streaming and wakes it again only after R2 commits", async () => {
    const f = fixture();
    const upload = await create(f);
    expect(f.watch).not.toHaveBeenCalled();
    expect((await f.run(request(upload.uploadPath))).status).toBe(201);
    expect(f.watch.mock.calls).toEqual([
      [{ kind: "watch", transcriptId: upload.transcriptId }],
      [{ kind: "watch", transcriptId: upload.transcriptId }],
    ]);
    expect(f.watch.mock.invocationCallOrder[0]).toBeLessThan(
      f.writeTranscript.mock.invocationCallOrder[0]!,
    );
    expect(f.watch.mock.invocationCallOrder[1]).toBeGreaterThan(
      f.writeTranscript.mock.invocationCallOrder[0]!,
    );
  });

  it("does not consume the upload when durable registration fails", async () => {
    const f = fixture();
    const upload = await create(f);
    f.watch.mockReturnValueOnce(
      Effect.fail(ServiceError({ operation: "TranscriptProcessor.watch" })),
    );
    expect((await f.run(request(upload.uploadPath))).status).toBe(502);
    expect(f.writeTranscript).not.toHaveBeenCalled();
    expect(f.objects.has(upload.objectKey)).toBe(false);
  });

  it("acknowledges committed content if the completion notification is lost", async () => {
    const f = fixture();
    const upload = await create(f);
    const register = f.watch.getMockImplementation()!;
    f.watch
      .mockImplementationOnce(register)
      .mockReturnValueOnce(Effect.fail(ServiceError({ operation: "TranscriptProcessor.watch" })));
    expect((await f.run(request(upload.uploadPath))).status).toBe(201);
    expect(f.watches.has(upload.transcriptId)).toBe(true);
    await f.poll();
    expect(f.json(jobKey(upload.transcriptId)).status).toBe("submitted");
  });

  it("creates a relative upload path with no signing credentials or embeddings", async () => {
    const f = fixture();
    const upload = await create(f);
    expect(upload).toEqual({
      transcriptId: expect.any(String),
      objectKey: `transcripts/${upload.transcriptId}.txt`,
      uploadPath: `/uploads/${upload.transcriptId}/content`,
      method: "PUT",
      status: "waiting",
      alreadyUploaded: false,
      expiresAt: expect.any(Number),
    });
    expect(f.objects.has(upload.objectKey)).toBe(false);
    expect(f.embed).not.toHaveBeenCalled();
    await f.poll();
    expect(f.embed).not.toHaveBeenCalled();
  });

  it("streams files larger than the JSON body limit and preserves every byte", async () => {
    const f = fixture();
    const bytes = new TextEncoder().encode("\uFEFFCafé 😀\r\n".repeat(2000));
    const upload = await create(f, bytes);
    const response = await f.run(request(upload.uploadPath, bytes));
    expect(response.status).toBe(201);
    expect(await response.json()).toMatchObject({
      transcriptId: upload.transcriptId,
      status: "uploaded",
      etag: expect.any(String),
    });
    expect(f.objects.get(upload.objectKey)?.bytes).toEqual(bytes);
    expect(f.writeTranscript.mock.calls[0]?.[1]).toBeInstanceOf(ReadableStream);
    expect(f.embed).not.toHaveBeenCalled();
    await f.poll();
    expect(f.embed).toHaveBeenCalled();
  });

  it("requires the API token for PUT and refuses other methods", async () => {
    const f = fixture();
    const upload = await create(f);
    expect(
      (await f.run(request(upload.uploadPath, "abc", { Authorization: "Bearer wrong" }))).status,
    ).toBe(401);
    const wrongMethod = await f.run(request(upload.uploadPath, "abc", {}, "POST"));
    expect(wrongMethod.status).toBe(405);
    expect(wrongMethod.headers.get("Allow")).toBe("PUT");
    expect(f.writeTranscript).not.toHaveBeenCalled();
  });

  it("rejects missing, expired, and completed upload jobs", async () => {
    const f = fixture();
    expect(
      (await f.run(request("/uploads/00000000-0000-0000-0000-000000000000/content"))).status,
    ).toBe(404);
    const upload = await create(f);
    f.putJson(jobKey(upload.transcriptId), {
      ...f.json(jobKey(upload.transcriptId)),
      uploadExpiresAt: 0,
    });
    expect((await f.run(request(upload.uploadPath))).status).toBe(410);
    f.putJson(jobKey(upload.transcriptId), {
      ...f.json(jobKey(upload.transcriptId)),
      status: "submitted",
    });
    expect((await f.run(request(upload.uploadPath))).status).toBe(409);
    expect(f.writeTranscript).not.toHaveBeenCalled();
  });

  it.each([
    [{ "Content-Type": "application/json" }, 415],
    [{ "Content-Encoding": "gzip" }, 415],
    [{ "Content-Length": "2" }, 400],
    [{ "Content-Length": "nope" }, 400],
  ] as const)("rejects invalid upload headers before storage: %j", async (headers, status) => {
    const f = fixture();
    const upload = await create(f);
    expect((await f.run(request(upload.uploadPath, "abc", headers))).status).toBe(status);
    expect(f.writeTranscript).not.toHaveBeenCalled();
  });

  it("rejects missing bodies", async () => {
    const f = fixture();
    const upload = await create(f);
    expect((await f.run(request(upload.uploadPath, null))).status).toBe(400);
    expect(f.writeTranscript).not.toHaveBeenCalled();
  });

  it("keeps completed originals immutable and supports retry after failure", async () => {
    const f = fixture();
    const upload = await create(f);
    f.writeTranscript.mockImplementationOnce(() =>
      Effect.fail(ServiceError({ operation: "R2.upload" })),
    );
    expect((await f.run(request(upload.uploadPath))).status).toBe(502);
    expect(f.objects.has(upload.objectKey)).toBe(false);
    expect((await f.run(request(upload.uploadPath, "ab"))).status).toBe(400);
    expect(f.objects.has(upload.objectKey)).toBe(false);
    expect((await f.run(request(upload.uploadPath))).status).toBe(201);
    expect((await f.run(request(upload.uploadPath, "xyz"))).status).toBe(409);
    expect(new TextDecoder().decode(f.objects.get(upload.objectKey)!.bytes)).toBe("abc");
  });
});
