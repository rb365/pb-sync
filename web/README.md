# Relay UI

React and Vite chat. It imports `@rocicorp/zero@1.11.3` and nothing else talks to the sync socket.

The production build is written to `../ui/dist` and embedded in the Go binary. From the repo root:

```bash
go build -o bin/relay ./cmd/relay
./bin/relay serve --http 127.0.0.1:47221
```

`npm run dev` uses port 47231 and proxies `/sync`, `/api`, and `/healthz` to `127.0.0.1:47221`.
