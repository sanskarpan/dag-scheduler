package gateway

import (
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"dag-scheduler/internal/events"
	"dag-scheduler/internal/store"
)

// handleSSELogs streams task logs via Server-Sent Events when ?follow=true,
// or returns the full log as a JSON array otherwise.
func (s *Server) handleSSELogs(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	taskID := chi.URLParam(r, "taskId")

	if r.URL.Query().Get("follow") != "true" {
		s.getTaskLogs(w, r)
		return
	}

	// SSE mode
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Find task instance key
	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	var tiKey store.TaskInstanceKey
	var found bool
	for _, ti := range tis {
		if ti.TaskID == taskID {
			tiKey = ti.Key()
			found = true
			break
		}
	}
	if !found {
		http.Error(w, "task instance not found", http.StatusNotFound)
		return
	}

	// Bug 22: subscribing AFTER GetLogs creates a window where log lines published
	// between the two calls are silently dropped.  Subscribe first, then drain
	// existing logs; duplicates cannot occur because the bus delivers events
	// published strictly after Subscribe returns.
	clientID := fmt.Sprintf("sse-logs-%s-%s-%s-%d", dagID, runID, taskID, time.Now().UnixNano())
	ch := s.bus.Subscribe(clientID)
	defer s.bus.Unsubscribe(clientID)

	existing, _ := s.store.GetLogs(r.Context(), tiKey)
	for _, line := range existing {
		fmt.Fprintf(w, "data: %s\n\n", line)
	}
	flusher.Flush()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	taskKey := tiKey.String()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			fmt.Fprintf(w, ": heartbeat\n\n")
			flusher.Flush()
		case evt, ok := <-ch:
			if !ok {
				return
			}
			if evt.Type == events.EvtTaskLog {
				if k, _ := evt.Extra["task"].(string); k == taskKey {
					line, _ := evt.Extra["line"].(string)
					fmt.Fprintf(w, "data: %s\n\n", line)
					flusher.Flush()
				}
			}
			// Stop streaming if task reached terminal state
			if isTerminalEvent(evt.Type) {
				if taskMatches(evt.Extra, dagID, runID, taskID) {
					fmt.Fprintf(w, "event: done\ndata: {}\n\n")
					flusher.Flush()
					return
				}
			}
		}
	}
}

func isTerminalEvent(t events.EventType) bool {
	switch t {
	case events.EvtTaskSuccess, events.EvtTaskFailed, events.EvtTaskSkipped, events.EvtTaskUpstreamFailed:
		return true
	}
	return false
}

func taskMatches(extra map[string]any, dagID, runID, taskID string) bool {
	return extra["dag_id"] == dagID && extra["run_id"] == runID && extra["task_id"] == taskID
}
