package scheduler

import (
	"sync"

	"dag-scheduler/internal/events"
)

type PoolStats struct {
	Total int
	Used  int
}

type pool struct {
	Name  string
	Slots int
	Used  int
}

type PoolManager struct {
	mu    sync.Mutex
	pools map[string]*pool
	bus   *events.Bus
}

func NewPoolManager(slots map[string]int, bus *events.Bus) *PoolManager {
	pm := &PoolManager{
		pools: make(map[string]*pool),
		bus:   bus,
	}
	for name, n := range slots {
		pm.pools[name] = &pool{Name: name, Slots: n}
	}
	if _, ok := pm.pools["default"]; !ok {
		pm.pools["default"] = &pool{Name: "default", Slots: 16}
	}
	return pm
}

func (pm *PoolManager) Lock()   { pm.mu.Lock() }
func (pm *PoolManager) Unlock() { pm.mu.Unlock() }

func (pm *PoolManager) TryAcquire(poolName string) bool {
	if poolName == "" {
		poolName = "default"
	}
	p, ok := pm.pools[poolName]
	if !ok {
		// unknown pool: allow (treat as unlimited)
		return true
	}
	if p.Used >= p.Slots {
		if pm.bus != nil {
			pm.bus.Publish(events.Event{Type: events.EvtPoolExhausted, Extra: map[string]any{"pool": poolName}})
		}
		return false
	}
	p.Used++
	if pm.bus != nil {
		pm.bus.Publish(events.Event{Type: events.EvtPoolSlotAcquired, Extra: map[string]any{"pool": poolName, "used": p.Used, "total": p.Slots}})
	}
	return true
}

func (pm *PoolManager) Release(poolName string) {
	if poolName == "" {
		poolName = "default"
	}
	pm.mu.Lock()
	p, ok := pm.pools[poolName]
	if !ok {
		pm.mu.Unlock()
		return
	}
	if p.Used > 0 {
		p.Used--
	}
	used, total := p.Used, p.Slots
	pm.mu.Unlock()
	if pm.bus != nil {
		pm.bus.Publish(events.Event{Type: events.EvtPoolSlotReleased, Extra: map[string]any{"pool": poolName, "used": used, "total": total}})
	}
}

func (pm *PoolManager) Stats() map[string]PoolStats {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	out := make(map[string]PoolStats, len(pm.pools))
	for name, p := range pm.pools {
		out[name] = PoolStats{Total: p.Slots, Used: p.Used}
	}
	return out
}

func (pm *PoolManager) Upsert(name string, slots int) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if p, ok := pm.pools[name]; ok {
		p.Slots = slots
	} else {
		pm.pools[name] = &pool{Name: name, Slots: slots}
	}
}
