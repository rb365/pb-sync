import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// where "pbsync-server serve --http ..." listens
const target = process.env.PBSYNC_SERVER || "http://127.0.0.1:8090";

export default defineConfig({
  plugins: [react()],
  resolve: { dedupe: ["react", "react-dom"] }, // pbsync is linked: use this app's React
  server: {
    proxy: {
      "/api": target,
      "/sync": { target, ws: true },
    },
  },
});
