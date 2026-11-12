import { defineConfig } from "astro/config";
import cloudflare from "@astrojs/cloudflare";
import partytown from "@astrojs/partytown";
import sitemap from "@astrojs/sitemap";

const site = process.env.SITE_URL || "https://query.bronen.dev";
const publicPages = ["/", "/transcripts", "/docs"];

export default defineConfig({
  site,
  integrations: [
    partytown(),
    sitemap({
      // Include the HTML docs endpoint and server-rendered home page explicitly.
      customPages: ["/", "/docs"].map((path) => new URL(path, site).href),
      filter: (page) => publicPages.includes(new URL(page).pathname.replace(/\/$/, "") || "/"),
    }),
  ],
  output: "server",
  adapter: cloudflare({ imageService: "passthrough" }),
  session: false,
  server: { host: "127.0.0.1", port: 8787 },
  vite: {
    environments: {
      ssr: { build: { sourcemap: true, minify: true } },
    },
  },
});
