package events

import "sync"

type EventType string

const (
	EvtSchedulerTick      EventType = "scheduler_tick"
	EvtSchedulerError     EventType = "scheduler_error"
	EvtDagRunCreated      EventType = "dag_run_created"
	EvtDagRunSuccess      EventType = "dag_run_success"
	EvtDagRunFailed       EventType = "dag_run_failed"
	EvtDagParsed          EventType = "dag_parsed"
	EvtDagParseError      EventType = "dag_parse_error"
	EvtTaskScheduled      EventType = "task_scheduled"
	EvtTaskQueued         EventType = "task_queued"
	EvtTaskClaimed        EventType = "task_claimed"
	EvtTaskStarted        EventType = "task_started"
	EvtTaskSuccess        EventType = "task_success"
	EvtTaskFailed         EventType = "task_failed"
	EvtTaskSkipped        EventType = "task_skipped"
	EvtTaskUpstreamFailed EventType = "task_upstream_failed"
	EvtTaskRetry          EventType = "task_retry"
	EvtTaskTimeout        EventType = "task_timeout"
	EvtTaskLog            EventType = "task_log"
	EvtTriggerEvaluated   EventType = "trigger_evaluated"
	EvtWorkerRegistered   EventType = "worker_registered"
	EvtWorkerHeartbeat    EventType = "worker_heartbeat"
	EvtWorkerOffline      EventType = "worker_offline"
	EvtWorkerDraining     EventType = "worker_draining"
	EvtZombieDetected     EventType = "zombie_detected"
	EvtLeaseExpired       EventType = "lease_expired"
	EvtDeadLetterPush     EventType = "dead_letter_push"
	EvtPoolSlotAcquired   EventType = "pool_slot_acquired"
	EvtPoolSlotReleased   EventType = "pool_slot_released"
	EvtPoolExhausted      EventType = "pool_exhausted"
	EvtXComPush           EventType = "xcom_push"
	EvtSensorPoke         EventType = "sensor_poke"
	EvtSensorReschedule   EventType = "sensor_reschedule"
)

type Event struct {
	Type  EventType      `json:"type"`
	Extra map[string]any `json:"extra,omitempty"`
}

type Subscriber struct {
	ch chan Event
}

type Bus struct {
	mu          sync.RWMutex
	subscribers map[string]*Subscriber
}

func NewBus() *Bus {
	return &Bus{subscribers: make(map[string]*Subscriber)}
}

func (b *Bus) Publish(e Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, sub := range b.subscribers {
		select {
		case sub.ch <- e:
		default:
		}
	}
}

func (b *Bus) Subscribe(clientID string) <-chan Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	sub := &Subscriber{ch: make(chan Event, 256)}
	b.subscribers[clientID] = sub
	return sub.ch
}

func (b *Bus) Unsubscribe(clientID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sub, ok := b.subscribers[clientID]; ok {
		close(sub.ch)
		delete(b.subscribers, clientID)
	}
}
