import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 47322,
    strictPort: true,
    proxy: {
      "/replicache-push": "http://127.0.0.1:47321",
      "/replicache-pull": "http://127.0.0.1:47321",
      "/replicache-poke": {
        target: "http://127.0.0.1:47321",
        changeOrigin: true,
        configure: (proxy) => {
          proxy.on("proxyRes", (proxyRes) => {
            proxyRes.headers["cache-control"] = "no-cache, no-transform";
          });
        },
      },
      "/api": "http://127.0.0.1:47321",
    },
  },
});
