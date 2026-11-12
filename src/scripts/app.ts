import { uploadPresentation } from "./upload-status";
import { request } from "./api";
import { Schema } from "effect";
import {
  AnswerResponse,
  UploadCreatedResponse,
  UploadReceivedResponse,
  UploadStatusResponse,
} from "../shared/api-schemas";
import {
  queryEngine,
  responseKinds,
  type Passage,
  type QueryResult,
  ResponseChoice,
  type ResponseKind,
  SearchMode,
} from "./query";

const element = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const tokenInput = element<HTMLInputElement>("token");
const uploadForm = element<HTMLFormElement>("upload-form");
const uploadButton = element<HTMLButtonElement>("upload-button");
const uploadStatus = element<HTMLParagraphElement>("upload-status");
const uploadDetails = element<HTMLDetailsElement>("upload-details");
const uploadActions = element<HTMLUListElement>("upload-actions");
const checkButton = element<HTMLButtonElement>("check-status");
const searchForm = element<HTMLFormElement>("search-form");
const searchButton = element<HTMLButtonElement>("search-button");
const searchStatus = element<HTMLParagraphElement>("search-status");
const results = element<HTMLDivElement>("results");
const resultsSection = element<HTMLElement>("results-section");
let pollTimer: number | undefined;
let uploadController = new AbortController();
let currentUpload: { id: string; token: string; startedAt: number } | undefined;

const setStatus = (target: HTMLElement, message: string, error = false) => {
  target.textContent = message;
  target.dataset.error = String(error);
};
const token = () => {
  const value = tokenInput.value.trim();
  if (!value) {
    tokenInput.focus();
    throw new Error("Enter your API token first.");
  }
  return value;
};
const message = (error: unknown) =>
  error instanceof Error ? error.message : "Something went wrong. Please try again.";

const checkUpload = async () => {
  const current = currentUpload;
  if (!current) return;
  clearTimeout(pollTimer);
  const signal = uploadController.signal;
  checkButton.disabled = true;
  try {
    const job = await request(UploadStatusResponse, `/uploads/${current.id}`, current.token, {
      signal,
    });
    if (signal.aborted) return;
    const presentation = uploadPresentation(job);
    setStatus(uploadStatus, presentation.message, presentation.error);
    uploadActions.replaceChildren(
      ...presentation.details.map((text) => {
        const item = document.createElement("li");
        item.textContent = text;
        return item;
      }),
    );
    uploadDetails.hidden = presentation.details.length === 0;
    checkButton.hidden = false;
    if (presentation.terminal) return;
    if (Date.now() - current.startedAt < 10 * 60_000) {
      pollTimer = window.setTimeout(() => {
        void checkUpload();
      }, 10_000);
    } else {
      uploadStatus.textContent +=
        " You can check again below; indexing continues in the background.";
    }
  } catch (error) {
    if (!signal.aborted)
      setStatus(uploadStatus, `${message(error)} Use “Check indexing status” to try again.`, true);
  } finally {
    if (!signal.aborted) checkButton.disabled = false;
  }
};
checkButton.addEventListener("click", () => {
  void checkUpload();
});

uploadForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  clearTimeout(pollTimer);
  uploadController.abort();
  uploadController = new AbortController();
  const signal = uploadController.signal;
  currentUpload = undefined;
  uploadDetails.hidden = true;
  uploadActions.replaceChildren();
  checkButton.hidden = true;
  uploadButton.disabled = true;
  try {
    const auth = token();
    const file = element<HTMLInputElement>("transcript").files?.[0];
    if (!file || file.size === 0) throw new Error("Choose a nonempty transcript file.");
    if (file.size > 64 * 1024 * 1024) throw new Error("Choose a file no larger than 64 MiB.");
    const source = element<HTMLInputElement>("source").value.trim() || file.name.slice(0, 256);
    setStatus(uploadStatus, "Identifying transcript…");
    const sha256 = [
      ...new Uint8Array(await crypto.subtle.digest("SHA-256", await file.arrayBuffer())),
    ]
      .map((byte) => byte.toString(16).padStart(2, "0"))
      .join("");
    setStatus(uploadStatus, "Uploading transcript…");
    const upload = await request(UploadCreatedResponse, "/uploads", auth, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ source, sizeBytes: file.size, sha256 }),
      signal,
    });
    if (!upload.alreadyUploaded)
      await request(
        UploadReceivedResponse,
        upload.uploadPath,
        auth,
        {
          method: "PUT",
          headers: { "Content-Type": "text/plain; charset=utf-8" },
          body: file,
          signal,
        },
        5 * 60_000,
      );
    currentUpload = { id: upload.transcriptId, token: auth, startedAt: Date.now() };
    checkButton.hidden = false;
    await checkUpload();
  } catch (error) {
    if (!signal.aborted) setStatus(uploadStatus, message(error), true);
  } finally {
    if (!signal.aborted) uploadButton.disabled = false;
  }
});

const kindLabels: Record<ResponseKind, string> = {
  answer: "Natural-language answer",
  passages: "Matching passages",
  transcript: "Full transcript",
};
let downloadUrls: string[] = [];
const paragraph = (text: string, className = "") => {
  const p = document.createElement("p");
  p.className = className;
  p.textContent = text;
  return p;
};
const renderPassages = (matches: readonly Passage[]) => {
  const list = document.createElement("ol");
  for (const [index, match] of matches.entries()) {
    const item = document.createElement("li");
    item.className = "result";
    const heading = document.createElement("h4");
    heading.textContent = `${match.citation ? `[${match.citation}]` : `${index + 1}.`} ${match.source}`;
    item.append(
      heading,
      paragraph(
        match.reference
          ? `Original bytes ${match.reference.startByte}–${match.reference.endByte} (end exclusive)`
          : "Original byte range unavailable",
        "meta",
      ),
      paragraph(match.text, "passage"),
    );
    list.append(item);
  }
  return list;
};
const renderResult = (container: HTMLElement, result: QueryResult) => {
  if (result.data.retrieval.degraded)
    container.append(
      paragraph(
        `Only ${result.data.retrieval.usedModes.join(" and ")} search is currently available.`,
        "hint",
      ),
    );
  if (result.kind === "passages") {
    container.append(
      result.data.results.length
        ? renderPassages(result.data.results)
        : paragraph("No matching passages. Try another query or allow more time for indexing."),
    );
  } else if (result.kind === "answer") {
    const answer = result.data;
    container.append(
      paragraph(
        AnswerResponse.match(answer, {
          answered: (result) => result.answer,
          no_matches: () => "No matching passages were found to answer this question.",
          insufficient_context: () =>
            "The retrieved passages do not contain enough information to answer this question.",
        }),
        "answer",
      ),
    );
    if (answer.sources.length) {
      const sources = document.createElement("details");
      const summary = document.createElement("summary");
      summary.textContent = `Sources (${answer.sources.length})`;
      sources.append(summary, renderPassages(answer.sources));
      container.append(sources);
    }
  } else {
    const transcript = result.data;
    const url = URL.createObjectURL(transcript.blob);
    downloadUrls.push(url);
    const download = document.createElement("a");
    download.href = url;
    download.download = "transcript.txt";
    download.className = "download";
    download.textContent = "Download full transcript (.txt)";
    container.append(paragraph("The original conversation behind the highest-ranked passage."));
    if (transcript.startByte !== null && transcript.endByte !== null)
      container.append(
        paragraph(
          `Matching passage: bytes ${transcript.startByte}–${transcript.endByte} (end exclusive).`,
          "hint",
        ),
      );
    container.append(download);
    if (transcript.truncated)
      container.append(
        paragraph(
          "Showing the beginning of a long transcript. Download the file to read the entire conversation.",
          "hint",
        ),
      );
    const preview = document.createElement("pre");
    preview.className = "transcript-preview";
    preview.textContent = transcript.preview;
    container.append(preview);
  }
};

searchForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (searchButton.disabled) return;
  searchButton.disabled = true;
  searchForm.setAttribute("aria-busy", "true");
  downloadUrls.forEach((url) => URL.revokeObjectURL(url));
  downloadUrls = [];
  results.replaceChildren();
  resultsSection.hidden = true;
  try {
    const auth = token();
    const query = element<HTMLTextAreaElement>("query").value.trim();
    if (!query) throw new Error("Enter a question or a few keywords.");
    const mode = Schema.decodeUnknownSync(SearchMode)(
      element<HTMLSelectElement>("search-mode").value,
    );
    const choice = Schema.decodeUnknownSync(ResponseChoice)(
      element<HTMLSelectElement>("response-type").value,
    );
    const kinds = responseKinds(choice);
    setStatus(searchStatus, "Running query… Results will appear as they finish.");
    resultsSection.hidden = false;
    const completed = await Promise.all(
      kinds.map(async (kind) => {
        const section = document.createElement("section");
        section.className = "response result";
        const heading = document.createElement("h3");
        heading.textContent = `${kindLabels[kind]} · ${mode}`;
        const content = document.createElement("div");
        content.setAttribute("aria-live", "polite");
        content.append(paragraph(kind === "answer" ? "Generating an answer…" : "Searching…"));
        section.append(heading, content);
        results.append(section);
        try {
          const result = await queryEngine(query, mode, kind, auth);
          content.replaceChildren();
          renderResult(content, result);
          return true;
        } catch (error) {
          content.replaceChildren(paragraph(message(error), "response-error"));
          return false;
        }
      }),
    );
    const successful = completed.filter(Boolean).length;
    setStatus(
      searchStatus,
      successful === kinds.length
        ? "Query complete."
        : successful
          ? `${successful} of ${kinds.length} responses completed. See the error below for the remaining responses.`
          : "The query could not be completed. See the error below and try again.",
      successful === 0,
    );
  } catch (error) {
    setStatus(searchStatus, message(error), true);
  } finally {
    searchButton.disabled = false;
    searchForm.removeAttribute("aria-busy");
  }
});
