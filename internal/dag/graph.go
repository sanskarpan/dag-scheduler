package dag

import (
	"errors"
	"fmt"
	"sort"
	"time"
)

var ErrCycleDetected = errors.New("dag contains a cycle")

func (d *DAG) BuildGraph() error {
	d.taskMap = make(map[string]*TaskDef, len(d.Tasks))
	d.upstream = make(map[string][]string)
	d.downstream = make(map[string][]string)

	for i := range d.Tasks {
		t := &d.Tasks[i]
		if t.TaskID == "" {
			return errors.New("task with empty task_id")
		}
		if _, dup := d.taskMap[t.TaskID]; dup {
			return fmt.Errorf("duplicate task_id %q", t.TaskID)
		}
		d.taskMap[t.TaskID] = t
	}

	for _, t := range d.Tasks {
		for _, up := range t.DependsOn {
			if _, ok := d.taskMap[up]; !ok {
				return fmt.Errorf("task %q depends on unknown task %q", t.TaskID, up)
			}
			if up == t.TaskID {
				return fmt.Errorf("%w: self-loop on task %q", ErrCycleDetected, t.TaskID)
			}
			d.upstream[t.TaskID] = append(d.upstream[t.TaskID], up)
			d.downstream[up] = append(d.downstream[up], t.TaskID)
		}
	}

	inDegree := make(map[string]int, len(d.Tasks))
	for _, t := range d.Tasks {
		inDegree[t.TaskID] = len(d.upstream[t.TaskID])
	}

	ready := make([]string, 0, len(d.Tasks))
	for id, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)

	order := make([]string, 0, len(d.Tasks))
	for len(ready) > 0 {
		n := ready[0]
		ready = ready[1:]
		order = append(order, n)

		var newlyReady []string
		for _, down := range d.downstream[n] {
			inDegree[down]--
			if inDegree[down] == 0 {
				newlyReady = append(newlyReady, down)
			}
		}
		sort.Strings(newlyReady)
		ready = append(ready, newlyReady...)
		sort.Strings(ready)
	}

	if len(order) != len(d.Tasks) {
		cycle := d.findCycle()
		return fmt.Errorf("%w: %v", ErrCycleDetected, cycle)
	}

	d.topoOrder = order
	return nil
}

func (d *DAG) findCycle() []string {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(d.Tasks))
	var stack []string
	var cycle []string

	var dfs func(string) bool
	dfs = func(n string) bool {
		color[n] = gray
		stack = append(stack, n)
		for _, down := range d.downstream[n] {
			if color[down] == gray {
				for i, s := range stack {
					if s == down {
						cycle = append([]string{}, stack[i:]...)
						break
					}
				}
				cycle = append(cycle, down)
				return true
			}
			if color[down] == white && dfs(down) {
				return true
			}
		}
		color[n] = black
		stack = stack[:len(stack)-1]
		return false
	}

	for _, t := range d.Tasks {
		if color[t.TaskID] == white && dfs(t.TaskID) {
			return cycle
		}
	}
	return nil
}

func (d *DAG) TopoOrder() []string        { return d.topoOrder }
func (d *DAG) Upstream(id string) []string   { return d.upstream[id] }
func (d *DAG) Downstream(id string) []string { return d.downstream[id] }
func (d *DAG) Task(id string) *TaskDef       { return d.taskMap[id] }

func (d *DAG) LeafTasks() []string {
	var leaves []string
	for _, t := range d.Tasks {
		if len(d.downstream[t.TaskID]) == 0 {
			leaves = append(leaves, t.TaskID)
		}
	}
	sort.Strings(leaves)
	return leaves
}

func (d *DAG) RootTasks() []string {
	var roots []string
	for _, t := range d.Tasks {
		if len(d.upstream[t.TaskID]) == 0 {
			roots = append(roots, t.TaskID)
		}
	}
	sort.Strings(roots)
	return roots
}

func (d *DAG) CriticalPath(durations map[string]time.Duration) []string {
	dist := make(map[string]time.Duration)
	prev := make(map[string]string)

	for _, id := range d.topoOrder {
		d_val := durations[id]
		for _, up := range d.upstream[id] {
			candidate := dist[up] + d_val
			if candidate > dist[id] {
				dist[id] = candidate
				prev[id] = up
			}
		}
		if dist[id] == 0 {
			dist[id] = d_val
		}
	}

	var end string
	var maxDist time.Duration
	for _, id := range d.LeafTasks() {
		if dist[id] > maxDist {
			maxDist = dist[id]
			end = id
		}
	}

	var path []string
	for cur := end; cur != ""; cur = prev[cur] {
		path = append([]string{cur}, path...)
	}
	return path
}
