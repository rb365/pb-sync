package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Server is a freshly seeded, freshly started system under test.
type Server struct {
	BaseURL string
	Procs   ProcSet
	Info    map[string]string
	stops   []func()
}

func (s *Server) Stop() {
	for i := len(s.stops) - 1; i >= 0; i-- {
		s.stops[i]()
	}
}

// startProc starts a command in its own process group with output to logPath.
func startProc(logPath, dir string, env []string, name string, args ...string) (*exec.Cmd, error) {
	lf, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stdout = lf
	cmd.Stderr = lf
	cmd.Env = append(os.Environ(), env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		lf.Close()
		return nil, err
	}
	go func() { cmd.Wait(); lf.Close() }()
	return cmd, nil
}

func stopProc(cmd *exec.Cmd) func() {
	return func() {
		if cmd == nil || cmd.Process == nil {
			return
		}
		pgid := cmd.Process.Pid
		syscall.Kill(-pgid, syscall.SIGTERM)
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if syscall.Kill(pgid, 0) != nil {
				return
			}
			// reap check: a zombie still answers kill(0); look at /proc state
			if st, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pgid)); err != nil || strings.Contains(string(st), ") Z ") {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		syscall.Kill(-pgid, syscall.SIGKILL)
	}
}

func runCmd(logPath, dir string, env []string, name string, args ...string) error {
	lf, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer lf.Close()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stdout = lf
	cmd.Stderr = lf
	cmd.Env = append(os.Environ(), env...)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %v: %w (see %s)", name, args, err, logPath)
	}
	return nil
}

func waitHTTP(url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := httpClient.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", url)
}

func waitTCP(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			c.Close()
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}

func expand(tmpl string, vars map[string]string) []string {
	var out []string
	for _, f := range strings.Fields(tmpl) {
		for k, v := range vars {
			f = strings.ReplaceAll(f, "{"+k+"}", v)
		}
		out = append(out, f)
	}
	return out
}

// startSystem seeds a fresh database and starts a fresh server for one run.
func startSystem(ctx context.Context, cfg *Config, runDir string) (*Server, error) {
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, err
	}
	switch systemAdapter(cfg.System) {
	case "pbsync", "pocketbase":
		return startPB(cfg, runDir)
	case "meteor":
		return startMeteor(cfg, runDir)
	}
	return nil, fmt.Errorf("unknown system %q", cfg.System)
}

func pbVars(cfg *Config, dataDir string) map[string]string {
	sync, mode, rules := "on", "incremental", "join"
	switch cfg.System {
	case "pbsync-rerun":
		mode = "rerun"
	case "pocketbase-join":
		sync = "off"
	case "pocketbase-simple":
		sync, rules = "off", "simple"
	}
	return map[string]string{
		"dir": dataDir, "port": strconv.Itoa(cfg.Port),
		"agents": strconv.Itoa(cfg.A), "conversations": strconv.Itoa(cfg.C), "messages": strconv.Itoa(cfg.M),
		"sync": sync, "mode": mode, "rules": rules,
	}
}

func startPB(cfg *Config, runDir string) (*Server, error) {
	dataDir := filepath.Join(runDir, "pb_data")
	os.RemoveAll(dataDir)
	vars := pbVars(cfg, dataDir)
	t0 := time.Now()
	if cfg.PBTemplate {
		// Seed once per size into a template and copy it per run (byte-identical to a
		// fresh seed; avoids re-hashing every password each run).
		tmpl := filepath.Join(cfg.WorkDir, fmt.Sprintf("pb-template-%d-%d-%d", cfg.A, cfg.C, cfg.M))
		if _, err := os.Stat(filepath.Join(tmpl, ".complete")); err != nil {
			os.RemoveAll(tmpl)
			tv := pbVars(cfg, tmpl)
			if err := runCmd(filepath.Join(runDir, "seed.log"), runDir, nil, cfg.ServerBin, expand(cfg.PBSeedArgs, tv)...); err != nil {
				return nil, err
			}
			os.WriteFile(filepath.Join(tmpl, ".complete"), nil, 0o644)
		}
		if err := runCmd(filepath.Join(runDir, "copy.log"), runDir, nil, "cp", "-a", tmpl, dataDir); err != nil {
			return nil, err
		}
	} else if err := runCmd(filepath.Join(runDir, "seed.log"), runDir, nil, cfg.ServerBin, expand(cfg.PBSeedArgs, vars)...); err != nil {
		return nil, err
	}
	if cfg.Workspaces > 1 {
		// `server seed` created the schema (single layout); replace the rows with
		// the isolated layout (see pbseed.go).
		cost := 10 // bcrypt.DefaultCost, as `server seed`
		if cfg.FastLogin {
			cost = 4
		}
		if err := seedPBLayout(filepath.Join(dataDir, "data.db"), cfg.A, cfg.C, cfg.M, cfg.Workspaces, cfg.seededWriters(), cost); err != nil {
			return nil, fmt.Errorf("isolated seed: %w", err)
		}
	}
	seedDur := time.Since(t0)
	cmd, err := startProc(filepath.Join(runDir, "server.log"), runDir, nil, cfg.ServerBin, expand(cfg.PBServeArgs, vars)...)
	if err != nil {
		return nil, err
	}
	s := &Server{
		BaseURL: fmt.Sprintf("http://127.0.0.1:%d", cfg.Port),
		Procs:   ProcSet{"server": cmd.Process.Pid},
		Info: map[string]string{
			"seed_args":  strings.Join(expand(cfg.PBSeedArgs, vars), " "),
			"serve_args": strings.Join(expand(cfg.PBServeArgs, vars), " "),
			"seed_time":  seedDur.String(),
		},
		stops: []func(){stopProc(cmd)},
	}
	if err := waitHTTP(s.BaseURL+"/api/health", 60*time.Second); err != nil {
		s.Stop()
		return nil, err
	}
	return s, nil
}

func startMeteor(cfg *Config, runDir string) (*Server, error) {
	dbPath := filepath.Join(runDir, "mongo")
	os.RemoveAll(dbPath)
	if err := os.MkdirAll(dbPath, 0o755); err != nil {
		return nil, err
	}
	s := &Server{BaseURL: fmt.Sprintf("http://127.0.0.1:%d", cfg.Port), Procs: ProcSet{}, Info: map[string]string{}}
	mongoAddr := fmt.Sprintf("127.0.0.1:%d", cfg.MongoPort)
	mongod, err := startProc(filepath.Join(runDir, "mongod.log"), runDir, nil, cfg.Mongod,
		"--replSet", "rs0", "--dbpath", dbPath, "--port", strconv.Itoa(cfg.MongoPort),
		"--bind_ip", "127.0.0.1", "--quiet")
	if err != nil {
		return nil, err
	}
	s.stops = append(s.stops, stopProc(mongod))
	s.Procs["mongod"] = mongod.Process.Pid
	if err := waitTCP(mongoAddr, 60*time.Second); err != nil {
		s.Stop()
		return nil, err
	}
	t0 := time.Now()
	if err := runCmd(filepath.Join(runDir, "seed.log"), filepath.Dir(cfg.MeteorSeed), nil, cfg.MeteorNode, cfg.MeteorSeed,
		"--mongo", "mongodb://"+mongoAddr+"/meteor", "--init-rs",
		"--agents", strconv.Itoa(cfg.A), "--conversations", strconv.Itoa(cfg.C), "--messages", strconv.Itoa(cfg.M)); err != nil {
		s.Stop()
		return nil, err
	}
	s.Info["seed_time"] = time.Since(t0).String()
	env := []string{
		"NODE_ENV=production",
		"PORT=" + strconv.Itoa(cfg.Port),
		"ROOT_URL=" + s.BaseURL,
		"MONGO_URL=mongodb://" + mongoAddr + "/meteor?replicaSet=rs0&directConnection=true",
		"MONGO_OPLOG_URL=mongodb://" + mongoAddr + "/local?replicaSet=rs0&directConnection=true",
	}
	logPath := filepath.Join(runDir, "meteor.log")
	node, err := startProc(logPath, cfg.MeteorBundle, env, cfg.MeteorNode, "main.js")
	if err != nil {
		s.Stop()
		return nil, err
	}
	s.stops = append(s.stops, stopProc(node))
	s.Procs["node"] = node.Process.Pid
	if err := waitHTTP(s.BaseURL+"/", 120*time.Second); err != nil {
		s.Stop()
		return nil, err
	}
	// The app logs whether oplog tailing is active; refuse to benchmark without it.
	var banner string
	for i := 0; i < 100 && banner == ""; i++ {
		f, _ := os.Open(logPath)
		if f != nil {
			sc := bufio.NewScanner(f)
			for sc.Scan() {
				if strings.HasPrefix(sc.Text(), "[bench]") {
					banner = sc.Text()
				}
			}
			f.Close()
		}
		if banner == "" {
			time.Sleep(100 * time.Millisecond)
		}
	}
	s.Info["banner"] = banner
	if !strings.Contains(banner, "oplog=on") || !strings.Contains(banner, "NODE_ENV=production") {
		s.Stop()
		return nil, fmt.Errorf("meteor not in production/oplog mode: %q", banner)
	}
	return s, nil
}
