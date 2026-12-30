// Command pbsyncbench is the load generator for the pbsync / PocketBase / Meteor
// comparison described in ../PLAN.md ("Benchmark").
//
//	pbsyncbench run -system meteor -scenario s1 -n 20 -out ../results
//	pbsyncbench summarize ../results
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
)

type Config struct {
	System   string
	Scenario string
	Rep      int
	OutDir   string
	WorkDir  string
	Port     int

	// Sizes (PLAN.md defaults).
	A, C, M int // agents, open conversations, messages per conversation
	N       int // clients
	R       int // S1 writes per second
	T       int // S1 seconds
	W       int // S3 writes while disconnected
	X       int // S4 total writes
	K       int // S4 writers
	S1W     int // S1 writers

	Settle          float64 // seconds to wait for deliveries after the last write
	IdleTimeout     float64
	ConnectParallel int // 0 = all clients connect at once
	LoginParallel   int
	PhaseTimeout    float64
	Workspace       string
	Password        string
	PBTemplate      bool
	ServerBin       string
	PBSeedArgs      string
	PBServeArgs     string
	Mongod          string
	MongoPort       int
	MeteorBundle    string
	MeteorNode      string
	MeteorSeed      string
	KeepRunDir      bool
	Workspaces      int // 1 = single layout; >1 = isolated workspaces, C and M per workspace
	Label           string
	SourceAddrs     int
	FastLogin       bool
	ExternalBaseURL string
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: pbsyncbench run|real|summarize ...")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		runCmdMain(os.Args[2:])
	case "real": // the real-life scenarios (real.go)
		realMain(os.Args[2:])
	case "real-canary": // started by them
		canaryMain(os.Args[2:])
	case "summarize":
		summarizeMain(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "usage: pbsyncbench run|real|summarize ...")
		os.Exit(2)
	}
}

func runCmdMain(argv []string) {
	home := os.Getenv("HOME")
	cfg := &Config{}
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.StringVar(&cfg.System, "system", "", "pbsync-incremental|pbsync-rerun|pocketbase-join|pocketbase-simple|meteor|meteor-flat")
	fs.StringVar(&cfg.Scenario, "scenario", "s1", "s1|s2|s3|s4")
	fs.IntVar(&cfg.Rep, "rep", 1, "repetition number (recorded only)")
	fs.StringVar(&cfg.OutDir, "out", "../results", "directory for the JSON result")
	fs.StringVar(&cfg.WorkDir, "work", "", "scratch directory for databases and logs (required)")
	fs.IntVar(&cfg.Port, "port", 18090, "HTTP port of the system under test")
	fs.IntVar(&cfg.A, "agents", 500, "A: agents seeded")
	fs.IntVar(&cfg.C, "conversations", 200, "C: open conversations seeded")
	fs.IntVar(&cfg.M, "messages", 100, "M: messages per conversation seeded")
	fs.IntVar(&cfg.N, "n", 100, "N: clients")
	fs.IntVar(&cfg.R, "rate", 20, "R: S1 writes per second")
	fs.IntVar(&cfg.T, "duration", 30, "T: S1 seconds")
	fs.IntVar(&cfg.W, "w", 100, "W: S3 writes while all clients are disconnected")
	fs.IntVar(&cfg.X, "x", 2000, "X: S4 total writes")
	fs.IntVar(&cfg.K, "k", 8, "K: S4 concurrent writers")
	fs.IntVar(&cfg.S1W, "s1-writers", 4, "S1 writer connections (writes are spread round-robin)")
	fs.Float64Var(&cfg.Settle, "settle", 30, "seconds to wait for outstanding deliveries after the last write")
	fs.Float64Var(&cfg.IdleTimeout, "idle-timeout", 120, "max seconds to wait for the server to go idle")
	fs.IntVar(&cfg.ConnectParallel, "connect-parallel", 0, "max concurrent connects in the load phase (0 = all at once)")
	fs.IntVar(&cfg.LoginParallel, "login-parallel", 8, "max concurrent password logins (untimed)")
	fs.Float64Var(&cfg.PhaseTimeout, "phase-timeout", 300, "timeout for load/reconnect phases, seconds")
	fs.StringVar(&cfg.Workspace, "workspace", "ws0000000000001", "workspace id")
	fs.StringVar(&cfg.Password, "password", "benchpass123", "agent password")
	fs.BoolVar(&cfg.PBTemplate, "pb-template", false, "pbsync/PocketBase: seed once per size into a template dir and copy it per run")
	fs.StringVar(&cfg.ServerBin, "server-bin", "bin/pbsync-server", "pbsync server binary built from ../server (must not live under /tmp: PocketBase turns on dev mode there)")
	fs.StringVar(&cfg.PBSeedArgs, "pb-seed-args", "seed --dev=false --dir={dir} --agents={agents} --conversations={conversations} --messages={messages}", "seed command template")
	fs.StringVar(&cfg.PBServeArgs, "pb-serve-args", "serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}", "serve command template")
	devBundle := filepath.Join(home, ".meteor/packages/meteor-tool/3.6.1/mt-os.linux.x86_64/dev_bundle")
	fs.StringVar(&cfg.Mongod, "mongod", filepath.Join(devBundle, "mongodb/bin/mongod"), "mongod binary")
	fs.IntVar(&cfg.MongoPort, "mongo-port", 27117, "mongod port")
	fs.StringVar(&cfg.MeteorBundle, "meteor-bundle", "", "directory of the built Meteor bundle (contains main.js)")
	fs.StringVar(&cfg.MeteorNode, "meteor-node", filepath.Join(devBundle, "bin/node"), "node binary matching the bundle")
	fs.StringVar(&cfg.MeteorSeed, "meteor-seed", "../baselines/meteor-seed/seed.mjs", "Meteor seed script")
	fs.IntVar(&cfg.Workspaces, "workspaces", 1, "workspaces; with W > 1 -conversations and -messages are per workspace, agent n is only in workspace (n-1) mod W, client i uses its own workspace, and writers are seeded writer users with role agent on every workspace")
	fs.StringVar(&cfg.Label, "label", "", "name written to the result JSON instead of -system (e.g. to compare two server binaries); summarize groups by it")
	fs.IntVar(&cfg.SourceAddrs, "source-addrs", 0, "spread client connections over this many loopback source addresses 127.0.0.1.. (0 = auto: 1 per 5000 clients)")
	fs.BoolVar(&cfg.FastLogin, "fast-login", false, "isolated layout only: make the untimed password logins cheap (pbsync/PocketBase: passwords seeded with bcrypt cost 4; not available for Meteor). The timed paths are unchanged")
	fs.BoolVar(&cfg.KeepRunDir, "keep", false, "keep the run's database directory")
	fs.Parse(argv)
	if cfg.Workspaces < 1 {
		cfg.Workspaces = 1
	}
	if cfg.System == "" || systemAdapter(cfg.System) == "" || cfg.WorkDir == "" {
		fmt.Fprintln(os.Stderr, "need -system (valid) and -work")
		os.Exit(2)
	}
	for _, p := range []*string{&cfg.OutDir, &cfg.WorkDir, &cfg.ServerBin, &cfg.MeteorBundle, &cfg.MeteorSeed} {
		if *p != "" {
			if abs, err := filepath.Abs(*p); err == nil {
				*p = abs
			}
		}
	}
	raiseNofile()
	// Servers run in their own process group; stop them if we are interrupted or
	// killed by a timeout (otherwise they are orphaned and keep the port).
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		sig := <-sigs
		if srv := currentServer.Load(); srv != nil {
			fmt.Fprintf(os.Stderr, "%v: stopping the server under test\n", sig)
			srv.Stop()
		}
		os.Exit(130)
	}()
	if cfg.SourceAddrs == 0 {
		cfg.SourceAddrs = (cfg.N + cfg.S1W + cfg.K + 4999) / 5000
	}
	setSourceAddrs(cfg.SourceAddrs)
	if systemAdapter(cfg.System) == "meteor" && (cfg.Workspaces > 1 || cfg.FastLogin) {
		// Meteor was dropped from further testing before these modes were added.
		fmt.Fprintln(os.Stderr, "-workspaces > 1 and -fast-login are not implemented for the Meteor systems")
		os.Exit(2)
	}
	if cfg.FastLogin && cfg.Workspaces <= 1 {
		fmt.Fprintln(os.Stderr, "-fast-login needs -workspaces > 1 (the single layout uses `server seed`)")
		os.Exit(2)
	}
	res, err := runOne(cfg)
	if res != nil {
		path, werr := writeResult(cfg, res)
		if werr != nil {
			fmt.Fprintln(os.Stderr, "write result:", werr)
		} else {
			fmt.Println("result:", path)
		}
		printBrief(res)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "run failed:", err)
		os.Exit(1)
	}
}

// raiseNofile raises RLIMIT_NOFILE (children inherit it). As root with
// CAP_SYS_RESOURCE it lifts the hard limit too (up to fs.nr_open); otherwise it
// raises the soft limit to the hard limit.
func raiseNofile() {
	want := uint64(262144)
	if data, err := os.ReadFile("/proc/sys/fs/nr_open"); err == nil {
		var nr uint64
		fmt.Sscan(string(data), &nr)
		if nr > 0 && nr < want {
			want = nr
		}
	}
	var rl syscall.Rlimit
	syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl)
	if rl.Max < want {
		up := syscall.Rlimit{Cur: want, Max: want}
		if syscall.Setrlimit(syscall.RLIMIT_NOFILE, &up) == nil {
			return
		}
	}
	rl.Cur = rl.Max
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		fmt.Fprintln(os.Stderr, "setrlimit:", err)
	}
	syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl)
	if rl.Cur < 4096 {
		fmt.Fprintf(os.Stderr, "warning: open-file limit is only %d\n", rl.Cur)
	}
}

func nofile() uint64 {
	var rl syscall.Rlimit
	syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl)
	return rl.Cur
}

// perWS is the number of conversations (open + closed) per workspace.
func (c *Config) perWS() int { return c.C + c.C/4 }

// seededWriters is the number of writer users seeded in the isolated layout
// (enough for every scenario); 0 in the single layout.
func (c *Config) seededWriters() int {
	if c.Workspaces <= 1 {
		return 0
	}
	return max(c.S1W, c.K, 1)
}

func (c *Config) layout() string {
	if c.Workspaces <= 1 {
		return "single"
	}
	return fmt.Sprintf("isolated-w%d-c%d-m%d", c.Workspaces, c.C, c.M)
}

// currentServer is the system under test of the running run (for signal cleanup).
var currentServer atomic.Pointer[Server]
