import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const api = process.env.ROC_API_URL ?? "http://127.0.0.1:17000";
const dispatch = process.env.ROC_DISPATCH_URL ?? "http://127.0.0.1:18001";
const proxy = {
  "/dispatch": { target: dispatch, changeOrigin: true, rewrite: (p: string) => p.replace(/^\/dispatch/, "") },
  "/api": { target: api, changeOrigin: true },
  "/ws": { target: api.replace(/^http/, "ws"), ws: true },
  "/metrics": { target: api },
  "/healthz": { target: api },
};

export default defineConfig({
  plugins: [react()],
  server: { host: "127.0.0.1", port: 17173, strictPort: true, proxy },
  preview: { host: "127.0.0.1", port: 17173, strictPort: true, proxy },
  build: { chunkSizeWarningLimit: 1200 },
});
