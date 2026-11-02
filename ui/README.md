# Sable demo

React + Vite UI embedded into the `sable` binary. The root README has the
build and the one start command. `npm run dev` serves this package on port
8740 and proxies `/api`, `/yjs`, and `/hocuspocus` to `127.0.0.1:8741`.
`npm run build` writes `../pb_public`, which `go build` embeds.
