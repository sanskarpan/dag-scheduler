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

	// Bug 19: the original O(n) forward walk from StartDate is prohibitively slow
	// for dense schedules (e.g. @minutely) over long time ranges.
	//
	// sched.Next(t) is monotonically non-decreasing in t, so we can binary search
	// on the time axis to find the boundary where Next first returns a value >=
	// before.  O(log((before - StartDate) / 1s)) iterations ≈ 58 for a 10-year
	// window, vs millions for @minutely.
	lo := d.StartDate
	if sched.Next(lo).IsZero() || !sched.Next(lo).Before(before) {
		return time.Time{}
	}
	hi := before
	for hi.Sub(lo) > time.Second {
		mid := lo.Add(hi.Sub(lo) / 2)
		n := sched.Next(mid)
		if !n.IsZero() && n.Before(before) {
			lo = mid
		} else {
			hi = mid
		}
	}
	result := sched.Next(lo)
	if result.IsZero() || !result.Before(before) {
		return time.Time{}
	}
	return result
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
