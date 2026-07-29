package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

var serverURL string

func main() {
	workerID := flag.String("worker-id", "worker-1", "unique worker ID")
	capacity := flag.Int("capacity", 4, "max concurrent tasks")
	server := flag.String("server", "http://localhost:8080", "scheduler server URL")
	flag.Parse()
	serverURL = *server

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := register(*workerID, *capacity); err != nil {
		log.Fatalf("register: %v", err)
	}
	defer deregister(*workerID)

	log.Printf("Worker %s registered, capacity=%d", *workerID, *capacity)

	var wg sync.WaitGroup
	sem := make(chan struct{}, *capacity)

	claimTick := time.NewTicker(200 * time.Millisecond)
	defer claimTick.Stop()
	hbTick := time.NewTicker(10 * time.Second)
	defer hbTick.Stop()

	var mu sync.Mutex
	activeTasks := 0

	for {
		select {
		case <-ctx.Done():
			drain(*workerID)
			wg.Wait()
			return
		case <-hbTick.C:
			mu.Lock()
			n := activeTasks
			mu.Unlock()
			_ = heartbeat(*workerID, n)
		case <-claimTick.C:
			select {
			case sem <- struct{}{}:
			default:
				continue
			}
			task, ok := claimTask(*workerID)
			if !ok {
				<-sem
				continue
			}
			mu.Lock()
			activeTasks++
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer func() {
					<-sem
					mu.Lock()
					activeTasks--
					mu.Unlock()
					wg.Done()
				}()
				execState, errMsg := runTask(ctx, task)
				key := extractKey(task)
				if key != "" {
					_ = completeTask(*workerID, key, execState, errMsg)
				}
			}()
		}
	}
}

func post(path string, body any) (*http.Response, error) {
	b, _ := json.Marshal(body)
	return http.Post(serverURL+"/api/v1"+path, "application/json", bytes.NewReader(b))
}

func register(workerID string, capacity int) error {
	h, _ := os.Hostname()
	resp, err := post("/workers/register", map[string]any{
		"worker_id": workerID,
		"capacity":  capacity,
		"hostname":  h,
	})
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("register failed: %s", resp.Status)
	}
	return nil
}

func deregister(workerID string) {
	req, _ := http.NewRequest(http.MethodDelete, serverURL+"/api/v1/workers/"+workerID, nil)
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		resp.Body.Close()
	}
}

func drain(workerID string) {
	resp, err := post("/workers/"+workerID+"/drain", nil)
	if err == nil {
		resp.Body.Close()
	}
}

func heartbeat(workerID string, activeTasks int) error {
	resp, err := post("/workers/"+workerID+"/heartbeat", map[string]any{"active_tasks": activeTasks})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func claimTask(workerID string) (map[string]any, bool) {
	resp, err := post("/tasks/claim", map[string]any{"worker_id": workerID})
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, false
	}
	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, false
	}
	return result, true
}

func extractKey(task map[string]any) string {
	ti, ok := task["task_instance"].(map[string]any)
	if !ok {
		return ""
	}
	dagID, _ := ti["DagID"].(string)
	runID, _ := ti["RunID"].(string)
	taskID, _ := ti["TaskID"].(string)
	tryNum, _ := ti["TryNumber"].(float64)
	return fmt.Sprintf("%s/%s/%s/%d", dagID, runID, taskID, int(tryNum))
}

func runTask(_ context.Context, _ map[string]any) (string, string) {
	// Placeholder: real workers embed operator registry
	time.Sleep(100 * time.Millisecond)
	return "success", ""
}

func completeTask(workerID, key, taskState, errMsg string) error {
	resp, err := post("/tasks/"+key+"/complete", map[string]any{
		"worker_id": workerID,
		"state":     taskState,
		"error":     errMsg,
	})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}
