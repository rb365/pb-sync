import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      '@': new URL('./src', import.meta.url).pathname,
    },
  },
  build: {
    outDir: '../pb_public',
    emptyOutDir: true,
    sourcemap: false,
  },
  server: {
    port: 8740,
    strictPort: true,
    proxy: {
      '/api': 'http://127.0.0.1:8741',
      '/yjs': { target: 'http://127.0.0.1:8741', ws: true },
      '/hocuspocus': { target: 'http://127.0.0.1:8741', ws: true },
    },
  },
})
