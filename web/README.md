# City Desk UI

React, Vite, and [simpleddp](https://github.com/Gregivy/simpleddp). The Go binary embeds the production build from `internal/ui/dist`.

```bash
npm install
npm run build
```

`npm run dev` proxies `/websocket` and `/api` to `127.0.0.1:8731`. Start `./pocket-ddp` first.
