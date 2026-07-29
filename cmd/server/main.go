package main

import (
	"context"
	"flag"
	"log"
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
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Event bus
	bus := events.NewBus()

	// DAG registry
	registry := dag.NewRegistry()
	if err := registry.Load(*dagDir); err != nil {
		log.Printf("warning: could not load dags from %s: %v", *dagDir, err)
	}

	// Metadata store
	st := store.NewMemoryStore()

	// XCom store
	xcomSt := xcom.NewMemoryXCom(bus)

	// Pool manager
	pools := scheduler.NewPoolManager(map[string]int{
		"default":       16,
		"heavy_compute": 4,
		"api_calls":     8,
	}, bus)

	// Task queue
	q := queue.NewTaskQueue(bus)

	// Scheduler
	schedCfg := scheduler.DefaultConfig()
	sched := scheduler.New(registry, st, q, pools, bus, schedCfg)

	// Reaper
	reaperCfg := scheduler.DefaultReaperConfig()
	reaper := scheduler.NewReaper(q, st, pools, bus, reaperCfg)

	// Operators
	ops := operator.DefaultRegistry()

	// Local executor
	execCfg := executor.DefaultLocalConfig()
	execCfg.NumWorkers = *workers
	exec := executor.NewLocal(q, st, registry, ops, xcomSt, pools, bus, execCfg)

	// Worker registry (for remote workers)
	workerReg := executor.NewWorkerRegistry(bus)

	// Remote executor (HTTP endpoints for remote workers)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	// Reaper — wire the worker tracker
	reaper.SetWorkerTracker(workerReg)

	// Gateway
	gw := gateway.NewServer(registry, st, xcomSt, bus, sched, pools, q, *dagDir, *port, workerReg, remoteExec)

	// Run all components
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error { return sched.Run(ctx) })
	g.Go(func() error { return reaper.Run(ctx) })
	g.Go(func() error { return exec.Run(ctx) })
	g.Go(func() error { return gw.Run(ctx) })

	log.Printf("DAG scheduler started on port %d, dag-dir=%s", *port, *dagDir)
	if err := g.Wait(); err != nil && err != context.Canceled {
		log.Printf("error: %v", err)
		os.Exit(1)
	}
}
