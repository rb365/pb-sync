# Vendored Instant client

Snapshot of [github.com/instantdb/instant](https://github.com/instantdb/instant) at commit `b97a1164fdc51f13498df68c3188801576c7b27d` (main, 2026-09-28).

The repository has no git tags and the GitHub releases list was empty. `client/packages/version/src/version.ts` says `v1.0.67`, which matches the then-current npm packages `@instantdb/core`, `@instantdb/react`, and `@instantdb/admin`. There was no upstream `NOTICE` file. The license is the Apache-2.0 text at `third_party/instant/LICENSE.md`, which covers the client and the server upstream.

## What was copied

Unmodified sources under `third_party/instant/client/packages/`:

| Package | Why |
| --- | --- |
| `core` | Session protocol, InstaQL, transactions, IndexedDB cache |
| `react` | `init`, `useQuery`, the chat UI |
| `react-common` | Imported by `react` |
| `version` | Imported by `core` and `react` (`v1.0.67`) |
| `admin` | Kept for a later admin path. Not wired |

`admin` imports `@instantdb/webhooks` and `@instantdb/eventsource`, which are not in this snapshot. Do not import `@instantdb/admin` from the example.

The snapshot is not under a top-level `vendor/` directory. Go treats that name as `-mod=vendor` and then refuses to download modules.

`third_party/instant/client/tsconfig.base.json` is the upstream base the package `tsconfig.json` files extend. It was not inside the package directories that were copied, and Vite refuses to transform a file whose tsconfig cannot resolve `extends`. The file is unmodified upstream JSON. No package source was edited.

## How the app imports it

`package.json` files inside the snapshot still point `main` at a `dist/` that was not copied. Nothing here depends on those builds. Vite and `tsx` alias the TypeScript sources:

- `@instantdb/core` → `third_party/instant/client/packages/core/src/index.ts`
- `@instantdb/react` → `third_party/instant/client/packages/react/src/index.ts`
- `@instantdb/react-common` → `third_party/instant/client/packages/react-common/src/index.ts`
- `@instantdb/version` → `third_party/instant/client/packages/version/src/index.ts`

Runtime packages those sources import (`uuid`, `mutative`, `eventsource`, `react`) are dependencies of this repo. The vendored sources were not edited.

## License

Vendored Instant code stays Apache-2.0, under `third_party/instant/LICENSE.md`. Code written for this repository is MIT, under the root `LICENSE`.
