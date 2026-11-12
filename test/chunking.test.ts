import { describe, expect, it } from "vitest";
import { nextPassage, tokenCount, WINDOW_BYTES } from "../src/server/query-engine/chunking";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
describe("transcript byte ranges", () => {
  it.each([
    "Short conversation.",
    "\uFEFFUser: Café e\u0301 😀 中文.\r\nAgent: Sim, ótimo!\r\n".repeat(180),
    "A long message without punctuation ".repeat(900),
    "x".repeat(18000),
    " \r\n".repeat(7000),
  ])("covers raw bytes without changing Unicode or line endings", (text) => {
    const bytes = encoder.encode(text);
    let start = 0;
    let covered = 0;
    let chunks = 0;
    while (start < bytes.length) {
      const passage = nextPassage(bytes.slice(start, start + WINDOW_BYTES), start, bytes.length);
      expect(passage.startByte).toBeLessThanOrEqual(covered);
      expect(passage.endByte).toBeGreaterThan(covered);
      expect(decoder.decode(bytes.slice(passage.startByte, passage.endByte))).toBe(passage.text);
      expect(tokenCount(passage.text)).toBeLessThanOrEqual(512);
      expect(passage.nextByte).toBeGreaterThan(start);
      expect(passage.nextByte).toBeLessThanOrEqual(passage.endByte);
      covered = passage.endByte;
      start = passage.nextByte;
      expect(++chunks).toBeLessThan(300);
    }
    expect(covered).toBe(bytes.length);
  });
  it("overlaps adjacent chunks and favors lines", () => {
    const bytes = encoder.encode(
      "User: Which database should we choose?\nAgent: SQLite runs without a separate server.\n".repeat(
        100,
      ),
    );
    const first = nextPassage(bytes.slice(0, WINDOW_BYTES), 0, bytes.length);
    expect(first.text.endsWith("\n")).toBe(true);
    expect(first.nextByte).toBeLessThan(first.endByte);
    expect(
      tokenCount(decoder.decode(bytes.slice(first.nextByte, first.endByte))),
    ).toBeLessThanOrEqual(50);
  });
  it("handles a range ending inside a UTF-8 sequence", () => {
    const bytes = encoder.encode("hello 😀 world");
    const chunk = nextPassage(bytes.slice(0, 8), 0, bytes.length);
    expect(chunk.text).toBe("hello ");
    expect(chunk.endByte).toBe(6);
  });
  it("rejects malformed UTF-8", () => {
    expect(() => nextPassage(new Uint8Array([0x61, 0xff, 0x62]), 0, 3)).toThrow("valid UTF-8");
  });
});
