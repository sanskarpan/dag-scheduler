package gateway

import (
	"context"
	"fmt"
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
	port           int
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
	s := &Server{
		registry:   registry,
		store:      st,
		xcomSt:     xcomSt,
		bus:        bus,
		sched:      sched,
		pools:      pools,
		queue:      q,
		dagDir:     dagDir,
		port:       port,
		workerReg:  workerReg,
		remoteExec: remoteExec,
	}
	s.scenarioRunner = simulation.NewScenarioRunner(registry, sched, st)
	return s
}

func (s *Server) Run(ctx context.Context) error {
	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware)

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
		// SSE log streaming (falls back to JSON array when ?follow=true is absent)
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

		// Remote worker API (mounted by RemoteExecutor)
		if s.remoteExec != nil {
			s.remoteExec.Mount(r)
		}
	})

	// WebSocket
	r.Get("/ws", s.handleWebSocket)

	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", s.port),
		Handler: r,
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
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
