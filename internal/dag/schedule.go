package dag

import (
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

var cronParser = cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

func (d *DAG) NextSchedule(after time.Time) time.Time {
	if d.Schedule == "" {
		return time.Time{}
	}
	sched, err := parseCron(d.Schedule)
	if err != nil {
		return time.Time{}
	}
	return sched.Next(after)
}

func (d *DAG) MostRecentSchedule(before time.Time) time.Time {
	if d.Schedule == "" {
		return time.Time{}
	}
	sched, err := parseCron(d.Schedule)
	if err != nil {
		return time.Time{}
	}

	// Walk backwards: find the most recent scheduled time before `before`
	// Start from start_date and step forward until we'd exceed `before`
	t := d.StartDate
	var prev time.Time
	for {
		next := sched.Next(t)
		if next.IsZero() || next.After(before) {
			break
		}
		prev = next
		t = next
	}
	return prev
}

func parseCron(expr string) (cron.Schedule, error) {
	// Support @daily, @hourly, @weekly, @once aliases via the descriptor parser
	// Standard 5-field cron (no seconds prefix)
	stdParser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	sched, err := stdParser.Parse(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid cron expression %q: %w", expr, err)
	}
	return sched, nil
}
