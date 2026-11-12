const files = import.meta.glob<string>("../../examples/postmortems/transcripts/*.txt", {
  query: "?raw",
  import: "default",
  eager: true,
});

export const sampleTranscripts = Object.entries(files)
  .map(([path, content]) => {
    const filename = path.slice(path.lastIndexOf("/") + 1);
    return {
      filename,
      content,
      title: filename
        .replace(/^\d+-/, "")
        .replace(/\.txt$/, "")
        .replaceAll("-", " "),
      href: `/transcripts/${filename}`,
      size: new TextEncoder().encode(content).byteLength,
    };
  })
  .sort((a, b) => a.filename.localeCompare(b.filename));
