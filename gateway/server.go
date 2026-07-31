package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/executor"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/simulation"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

// Config holds gateway-level runtime configuration.
type Config struct {
	Port       int
	APIKey     string  // empty = auth disabled (dev mode)
	RateRPS    float64 // requests per second per IP (0 = disabled)
	RateBurst  int
	MaxBodyMB  int64 // max request body in megabytes (default 1)
	CORSOrigin string // "*" or a specific origin
}

func DefaultConfig() Config {
	return Config{
		Port:      8080,
		RateRPS:   100,
		RateBurst: 200,
		MaxBodyMB: 1,
		// CORSOrigin intentionally empty — callers must set it explicitly via
		// --cors-origin flag or CORS_ORIGIN env var. Empty means same-origin only.
	}
}

type Server struct {
	registry       *dag.Registry
	store          store.MetadataStore
	xcomSt         *xcom.MemoryXCom
	bus            *events.Bus
	sched          *scheduler.Scheduler
	pools          *scheduler.PoolManager
	queue          *queue.TaskQueue
	dagDir         string
	scenarioRunner *simulation.ScenarioRunner
	workerReg      *executor.WorkerRegistry
	remoteExec     *executor.RemoteExecutor
	cfg            Config
	logger         *slog.Logger
	ready          func() bool // liveness/readiness probe hook
}

func NewServer(
	registry *dag.Registry,
	st store.MetadataStore,
	xcomSt *xcom.MemoryXCom,
	bus *events.Bus,
	sched *scheduler.Scheduler,
	pools *scheduler.PoolManager,
	q *queue.TaskQueue,
	dagDir string,
	port int,
	workerReg *executor.WorkerRegistry,
	remoteExec *executor.RemoteExecutor,
) *Server {
	return NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, dagDir, workerReg, remoteExec,
		Config{Port: port, RateRPS: 100, RateBurst: 200, MaxBodyMB: 1})
}

func NewServerWithConfig(
	registry *dag.Registry,
	st store.MetadataStore,
	xcomSt *xcom.MemoryXCom,
	bus *events.Bus,
	sched *scheduler.Scheduler,
	pools *scheduler.PoolManager,
	q *queue.TaskQueue,
	dagDir string,
	workerReg *executor.WorkerRegistry,
	remoteExec *executor.RemoteExecutor,
	cfg Config,
) *Server {
	s := &Server{
		registry:   registry,
		store:      st,
		xcomSt:     xcomSt,
		bus:        bus,
		sched:      sched,
		pools:      pools,
		queue:      q,
		dagDir:     dagDir,
		workerReg:  workerReg,
		remoteExec: remoteExec,
		cfg:        cfg,
		logger:     slog.Default(),
		ready:      func() bool { return true },
	}
	s.scenarioRunner = simulation.NewScenarioRunner(registry, sched, st)
	return s
}

// SetLogger replaces the default logger.
func (s *Server) SetLogger(l *slog.Logger) { s.logger = l }

// SetReadyFn sets a function used by /readyz to determine if the server is ready.
func (s *Server) SetReadyFn(fn func() bool) { s.ready = fn }

// Handler returns the HTTP handler for use in tests (httptest.NewServer).
func (s *Server) Handler() http.Handler { return s.router() }

func (s *Server) router() http.Handler {
	r := chi.NewRouter()

	// Observability & tracing
	r.Use(requestIDMiddleware)
	r.Use(slogMiddleware(s.logger))
	r.Use(middleware.Recoverer)

	// Security
	r.Use(securityHeadersMiddleware)
	r.Use(corsMiddleware(s.cfg.CORSOrigin))
	if s.cfg.RateRPS > 0 {
		r.Use(rateLimitMiddleware(s.cfg.RateRPS, s.cfg.RateBurst))
	}

	// Health probes and observability (unauthenticated)
	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)
	r.Get("/metrics", prometheusHandler().ServeHTTP)

	// All API routes require auth + body size cap
	r.Group(func(r chi.Router) {
		if s.cfg.APIKey != "" {
			r.Use(authMiddleware(s.cfg.APIKey))
		}
		r.Use(maxBodyMiddleware(s.cfg.MaxBodyMB << 20))

		r.Route("/api/v1", func(r chi.Router) {
			// DAGs
			r.Get("/dags", s.listDags)
			r.Get("/dags/{dagId}", s.getDag)
			r.Get("/dags/{dagId}/graph", s.getDagGraph)
			r.Post("/dags/{dagId}/trigger", s.triggerRun)
			r.Post("/dags/{dagId}/pause", s.pauseDag)
			r.Post("/dags/{dagId}/unpause", s.unpauseDag)
			r.Post("/dags/validate", s.validateDag)
			r.Post("/dags/reload", s.reloadDags)

			// Backfill
			r.Post("/dags/{dagId}/backfill", s.backfill)

			// Runs
			r.Get("/dags/{dagId}/runs", s.listRuns)
			r.Get("/dags/{dagId}/runs/{runId}", s.getRun)
			r.Post("/dags/{dagId}/runs/{runId}/clear", s.clearRun)
			r.Delete("/dags/{dagId}/runs/{runId}", s.deleteRun)

			// Task instances
			r.Get("/dags/{dagId}/runs/{runId}/tasks/{taskId}", s.getTaskInstance)
			r.Get("/dags/{dagId}/runs/{runId}/tasks/{taskId}/logs", s.handleSSELogs)
			r.Post("/dags/{dagId}/runs/{runId}/tasks/{taskId}/clear", s.clearTask)
			r.Post("/dags/{dagId}/runs/{runId}/tasks/{taskId}/mark", s.markTask)

			// XCom
			r.Get("/dags/{dagId}/runs/{runId}/xcom", s.getXCom)

			// Workers
			r.Get("/workers", s.listWorkers)

			// Pools
			r.Get("/pools", s.listPools)
			r.Post("/pools", s.createPool)

			// Dead letter
			r.Get("/deadletter", s.listDeadLetter)
			r.Post("/deadletter/{key}/replay", s.replayDeadLetter)

			// Metrics & scenarios
			r.Get("/metrics", s.getMetrics)
			r.Get("/scenarios", s.listScenarios)
			r.Post("/scenarios/{name}/run", s.runScenario)

			// Remote worker API
			if s.remoteExec != nil {
				s.remoteExec.Mount(r)
			}
		})

		// WebSocket (auth-gated)
		r.Get("/ws", s.handleWebSocket)
	})

	return r
}

func (s *Server) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", s.cfg.Port),
		Handler:           s.router(),
		ReadTimeout:       15 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      60 * time.Second, // generous for SSE/WS upgrade paths
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

// healthz returns 200 when the process is alive and the store is reachable.
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	if err := s.store.Ping(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db unavailable", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz returns 200 when the server is ready to serve traffic.
func (s *Server) readyz(w http.ResponseWriter, _ *http.Request) {
	if s.ready != nil && !s.ready() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func corsMiddleware(origin string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if origin != "" {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Request-ID")
				if r.Method == http.MethodOptions {
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}
