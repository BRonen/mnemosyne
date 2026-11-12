import type { GetStaticPaths, APIRoute } from "astro";
import { sampleTranscripts } from "../../data/sample-transcripts";

export const prerender = true;
export const getStaticPaths: GetStaticPaths = () =>
  sampleTranscripts.map(({ filename, content }) => ({
    params: { filename },
    props: { content },
  }));

export const GET: APIRoute<{ content: string }> = ({ props }) =>
  new Response(props.content, {
    headers: { "Content-Type": "text/plain; charset=utf-8" },
  });
