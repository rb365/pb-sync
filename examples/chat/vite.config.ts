import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const here = path.dirname(fileURLToPath(import.meta.url))
const repo = path.resolve(here, '../..')

const alias = {
  '@instantdb/core': path.join(repo, 'third_party/instant/client/packages/core/src/index.ts'),
  '@instantdb/react': path.join(repo, 'third_party/instant/client/packages/react/src/index.ts'),
  '@instantdb/react-common': path.join(repo, 'third_party/instant/client/packages/react-common/src/index.ts'),
  '@instantdb/version': path.join(repo, 'third_party/instant/client/packages/version/src/index.ts'),
}

export default defineConfig({
  root: here,
  plugins: [react()],
  resolve: { alias },
  // Vendored packages ship a tsconfig that extends a file we did not copy.
  // Give esbuild its own compiler options so it does not read those files.
  esbuild: {
    tsconfigRaw: {
      compilerOptions: {
        jsx: 'react-jsx',
        target: 'esnext',
        useDefineForClassFields: true,
      },
    },
  },
  server: {
    host: '0.0.0.0',
    port: 47331,
    strictPort: true,
    fs: { allow: [repo] },
  },
})
