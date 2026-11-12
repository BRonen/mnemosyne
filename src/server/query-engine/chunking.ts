import { Tokenizer } from "@huggingface/tokenizers";
import tokenizerJson from "./tokenizer/tokenizer.json";
import tokenizerConfig from "./tokenizer/tokenizer_config.json";
import { InvalidTranscript } from "./model";

// Immutable model data is bundled: no model downloads during a request.
const tokenizer = new Tokenizer(tokenizerJson, tokenizerConfig);
export const tokenCount = (text: string) =>
  tokenizer.encode(text, { add_special_tokens: true }).ids.length;
export const WINDOW_BYTES = 16 * 1024;
const TARGET_TOKENS = 350;
const OVERLAP_TOKENS = 50;
const encoder = new TextEncoder();

const codePointEnds = (text: string): number[] => {
  const ends = [0];
  let offset = 0;
  for (const point of text) {
    offset += point.length;
    ends.push(offset);
  }
  return ends;
};

const prefixEnd = (text: string, budget: number): number => {
  if (tokenCount(text) <= budget) return text.length;
  const ends = codePointEnds(text);
  let low = 1;
  let high = ends.length - 1;
  let best = 0;
  while (low <= high) {
    const middle = Math.floor((low + high) / 2);
    const end = ends[middle]!;
    if (tokenCount(text.slice(0, end)) <= budget) {
      best = end;
      low = middle + 1;
    } else high = middle - 1;
  }
  return best;
};

const boundary = (text: string, end: number): number => {
  const prefix = text.slice(0, end);
  // Prefer complete lines/paragraphs (including speaker turns), then sentences,
  // then words. Avoid tiny chunks just because an early boundary exists.
  for (const pattern of [/\r?\n/g, /[.!?]["')\]]*\s+/g, /\s+/g]) {
    let last = 0;
    for (const match of prefix.matchAll(pattern)) last = match.index + match[0].length;
    if (last >= end / 2) return last;
  }
  return end;
};

export const nextPassage = (bytes: Uint8Array, startByte: number, totalBytes: number) => {
  const atEnd = startByte + bytes.length === totalBytes;
  let text: string | undefined;
  // Range reads may end inside a UTF-8 code point. Only discard an incomplete
  // trailing point; an invalid sequence elsewhere must fail the transcript.
  for (let trim = 0; trim <= (atEnd ? 0 : 3); trim++) {
    const length = bytes.length - trim;
    if (length <= 0) break;
    try {
      text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
        bytes.subarray(0, length),
      );
      break;
    } catch {
      /* try removing the incomplete trailing code point */
    }
  }
  if (text === undefined) throw InvalidTranscript({ message: "Transcript must be valid UTF-8" });
  let candidate = text.slice(0, 4096);
  if (/[\uD800-\uDBFF]$/.test(candidate)) candidate = candidate.slice(0, -1);
  let end = prefixEnd(candidate, TARGET_TOKENS);
  if (!end) throw InvalidTranscript({ message: "Unable to split transcript" });
  if (!(atEnd && end === text.length)) end = boundary(candidate, end);
  const passage = text.slice(0, end);
  // Recheck after choosing a boundary: WordPiece counts can change at a cut.
  if (tokenCount(passage) > 512)
    throw InvalidTranscript({ message: "Passage exceeds model token limit" });
  const endByte = startByte + encoder.encode(passage).length;
  let overlapStart = end;
  if (endByte < totalBytes && /\S/.test(passage)) {
    // Find a bounded suffix on a word boundary without repeatedly tokenizing
    // every suffix in a long passage.
    const starts = [...passage.matchAll(/\s+/g)].map((match) => match.index + match[0].length);
    let low = 0;
    let high = starts.length - 1;
    while (low <= high) {
      const middle = Math.floor((low + high) / 2);
      const start = starts[middle]!;
      if (start > end / 2 && tokenCount(passage.slice(start)) <= OVERLAP_TOKENS) {
        overlapStart = start;
        high = middle - 1;
      } else low = middle + 1;
    }
  }
  return {
    text: passage,
    startByte,
    endByte,
    nextByte: startByte + encoder.encode(passage.slice(0, overlapStart)).length,
  };
};
