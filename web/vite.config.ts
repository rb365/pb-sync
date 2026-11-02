import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// The Go binary serves the production build. This dev server proxies the
// sync socket so `npm run dev` can talk to a running relay on :47221.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 47231,
    strictPort: true,
    proxy: {
      '/sync': { target: 'http://127.0.0.1:47221', ws: true },
      '/api': { target: 'http://127.0.0.1:47221' },
      '/healthz': { target: 'http://127.0.0.1:47221' },
    },
  },
  build: {
    outDir: '../ui/dist',
    emptyOutDir: true,
  },
})
