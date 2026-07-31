package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sync/errgroup"

	"dag-scheduler/gateway"
	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/executor"
	"dag-scheduler/internal/operator"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

func main() {
	dagDir := flag.String("dag-dir", "./dags", "directory containing DAG YAML files")
	port := flag.Int("port", 8080, "HTTP port")
	workers := flag.Int("workers", 4, "number of local executor workers")
	dbPath := flag.String("db", "", "SQLite database path (empty = in-memory)")
	apiKey := flag.String("api-key", os.Getenv("SCHEDULER_API_KEY"), "API key (or SCHEDULER_API_KEY env var)")
	corsOrigin := flag.String("cors-origin", os.Getenv("CORS_ORIGIN"), "allowed CORS origin (e.g. https://app.example.com; empty = same-origin only)")
	logFmt := flag.String("log-format", "text", "log format: text|json")
	healthcheck := flag.Bool("healthcheck", false, "run a single health check against the local server and exit (used by Docker HEALTHCHECK)")
	flag.Parse()

	// Docker HEALTHCHECK mode: probe /healthz and exit 0/1.
	if *healthcheck {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d/healthz", *port))
		if err != nil || resp.StatusCode != http.StatusOK {
			os.Exit(1)
		}
		os.Exit(0)
	}

	// ── Structured logging ───────────────────────────────────────────────────
	var handler slog.Handler
	if *logFmt == "json" {
		handler = slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})
	} else {
		handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// ── Event bus ────────────────────────────────────────────────────────────
	bus := events.NewBus()

	// ── DAG registry ─────────────────────────────────────────────────────────
	registry := dag.NewRegistry()
	if err := registry.Load(*dagDir); err != nil {
		logger.Warn("could not load dags", "dir", *dagDir, "err", err)
	}

	// ── Metadata store ───────────────────────────────────────────────────────
	var st store.MetadataStore
	if *dbPath != "" {
		sqlite, err := store.NewSQLiteStore(*dbPath)
		if err != nil {
			logger.Error("failed to open sqlite store", "path", *dbPath, "err", err)
			os.Exit(1)
		}
		defer sqlite.Close()
		st = sqlite
		logger.Info("using sqlite store", "path", *dbPath)
	} else {
		st = store.NewMemoryStore()
		logger.Info("using in-memory store (data will not persist across restarts)")
	}

	// ── XCom store ───────────────────────────────────────────────────────────
	xcomSt := xcom.NewMemoryXCom(bus)

	// ── Pool manager ─────────────────────────────────────────────────────────
	pools := scheduler.NewPoolManager(map[string]int{
		"default":       16,
		"heavy_compute": 4,
		"api_calls":     8,
	}, bus)

	// ── Task queue ───────────────────────────────────────────────────────────
	q := queue.NewTaskQueue(bus)

	// ── Scheduler ────────────────────────────────────────────────────────────
	schedCfg := scheduler.DefaultConfig()
	sched := scheduler.New(registry, st, q, pools, bus, schedCfg)

	// ── Reaper ───────────────────────────────────────────────────────────────
	reaperCfg := scheduler.DefaultReaperConfig()
	reaper := scheduler.NewReaper(q, st, pools, bus, reaperCfg)

	// ── Operators ────────────────────────────────────────────────────────────
	ops := operator.DefaultRegistry()

	// ── Local executor ───────────────────────────────────────────────────────
	execCfg := executor.DefaultLocalConfig()
	execCfg.NumWorkers = *workers
	exec := executor.NewLocal(q, st, registry, ops, xcomSt, pools, bus, execCfg)

	// ── Worker registry (remote workers) ─────────────────────────────────────
	workerReg := executor.NewWorkerRegistry(bus)

	// ── Remote executor ──────────────────────────────────────────────────────
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)
	reaper.SetWorkerTracker(workerReg)

	// ── Gateway ──────────────────────────────────────────────────────────────
	gwCfg := gateway.DefaultConfig()
	gwCfg.Port = *port
	gwCfg.APIKey = *apiKey
	gwCfg.CORSOrigin = *corsOrigin

	gw := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, *dagDir, workerReg, remoteExec, gwCfg)
	gw.SetLogger(logger.With("component", "gateway"))
	gw.SetReadyFn(sched.Running)

	// ── Run all components ───────────────────────────────────────────────────
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return sched.Run(ctx) })
	g.Go(func() error { return reaper.Run(ctx) })
	g.Go(func() error { return exec.Run(ctx) })
	g.Go(func() error { return gw.Run(ctx) })

	logger.Info("dag scheduler started", "port", *port, "dag_dir", *dagDir,
		"store", map[bool]string{true: "sqlite", false: "memory"}[*dbPath != ""],
		"auth", *apiKey != "")

	if err := g.Wait(); err != nil && err != context.Canceled {
		logger.Error("fatal error", "err", err)
		os.Exit(1)
	}
}
