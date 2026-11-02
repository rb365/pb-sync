package main

import (
	"log"
	"os"
	"strings"

	"github.com/pocketbase/pocketbase"
	"pocketddp/internal/chat"
)

const defaultAddr = "127.0.0.1:8731"

func main() {
	os.Args = defaultArgs(os.Args)
	app := pocketbase.New()
	chat.Register(app)
	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

// defaultArgs makes `./pocket-ddp` and `./pocket-ddp serve` listen on an
// uncommon port so the one start command in the README is enough.
func defaultArgs(args []string) []string {
	if len(args) <= 1 {
		return append(args, "serve", "--http", defaultAddr)
	}
	if args[1] != "serve" {
		return args
	}
	for _, a := range args[2:] {
		if a == "--http" || strings.HasPrefix(a, "--http=") {
			return args
		}
	}
	return append(args, "--http", defaultAddr)
}
