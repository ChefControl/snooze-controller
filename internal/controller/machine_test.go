package controller

import (
	"testing"
	"time"
)

var tm = Timing{Grace: time.Minute, Block: 2 * time.Second, Settle: 45 * time.Second, Deadline: 3 * time.Minute, Recovery: 2 * time.Minute, Offline: time.Minute}
var t0 = time.Date(2026, 12, 12, 3, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return t0.Add(-d) }

func TestDecide(t *testing.T) {
	awake := Observation{Now: t0, State: Awake, Enabled: true, Answering: true, LastSeen: ago(time.Second), QuietFor: time.Minute}
	blocked := awake
	blocked.Blocked, blocked.BlockedFor = true, 5*time.Second
	asleep := Observation{Now: t0, State: Snoozing, Since: ago(10 * time.Minute), Enabled: true, JobExists: true, JobCreated: ago(10 * time.Minute)}
	waking := Observation{Now: t0, State: Waking, Since: ago(20 * time.Second), Requested: true, JobExists: true, JobCreated: ago(10 * time.Minute)}
	for _, c := range []struct {
		name string
		o    Observation
		mod  func(*Observation)
		want Action
	}{
		{"nothing needs it", awake, func(o *Observation) {}, Block},
		{"no label yet", awake, func(o *Observation) { o.State = "" }, Block},
		{"requested", awake, func(o *Observation) { o.Requested = true }, None},
		{"quiet for less than the grace time", awake, func(o *Observation) { o.QuietFor = 59 * time.Second }, None},
		{"switched off", awake, func(o *Observation) { o.Enabled = false }, None},
		{"could not be woken again", awake, func(o *Observation) { o.CannotWake = "no relay" }, None},
		{"a MAC lookup is running", awake, func(o *Observation) { o.Occupied = true }, None},
		{"blocked, still settling", blocked, func(o *Observation) { o.BlockedFor = time.Second }, None},
		{"blocked, and still nothing needs it", blocked, func(o *Observation) {}, StartSnooze},
		{"blocked, but a request turned up", blocked, func(o *Observation) { o.Requested = true }, Unblock},
		{"blocked, but its relay died", blocked, func(o *Observation) { o.CannotWake = "no relay" }, Unblock},
		{"blocked, but switched off", blocked, func(o *Observation) { o.Enabled = false }, Unblock},
		{"blocked, then silent", blocked, func(o *Observation) { o.Answering = false }, None},
		{"silent briefly (reboot)", awake, func(o *Observation) { o.Answering, o.SilentFor = false, 59*time.Second }, None},
		{"silent too long (powered off, Windows)", awake, func(o *Observation) { o.Answering, o.SilentFor = false, time.Minute }, MarkSnoozing},
		{"powered off while switched off", awake, func(o *Observation) { o.Enabled, o.Answering, o.SilentFor = false, false, time.Minute }, MarkSnoozing},
		{"leftover snooze job", awake, func(o *Observation) { o.JobExists = true }, Repair},
		{"leftover maintenance condition", awake, func(o *Observation) { o.Marked, o.Enabled = true, false }, Repair},
		{"leftover snooze, not answering", awake, func(o *Observation) { o.JobExists, o.Marked, o.Answering = true, true, false }, MarkSnoozing},

		{"asleep", asleep, func(o *Observation) {}, None},
		{"asleep and requested", asleep, func(o *Observation) { o.Requested = true }, StartWake},
		{"requested, but it can't be woken", asleep, func(o *Observation) { o.Requested, o.CannotWake = true, "no relay" }, None},
		{"requested, pausing after a failed wake", asleep, func(o *Observation) { o.Requested, o.RetryAt = true, t0.Add(time.Second) }, None},
		{"requested, the pause is over", asleep, func(o *Observation) { o.Requested, o.RetryAt = true, t0 }, StartWake},
		{"found running", asleep, func(o *Observation) { o.Answering = true }, Recover},
		{"found running and requested", asleep, func(o *Observation) { o.Answering, o.Requested = true, true }, Recover},
		{"its job only just started", asleep, func(o *Observation) { o.Answering, o.JobCreated = true, ago(time.Minute) }, None},
		{"requested just after its job started", asleep, func(o *Observation) { o.Answering, o.JobCreated, o.Requested = true, ago(time.Second), true }, StartWake},
		{"crashed before the job", asleep, func(o *Observation) { o.Answering, o.JobExists = true, false }, Recover},

		{"not up yet", waking, func(o *Observation) {}, None},
		{"up", waking, func(o *Observation) { o.Answering, o.LastSeen = true, ago(time.Second) }, FinishWake},
		{"up, though nobody needs it any more", waking, func(o *Observation) { o.Answering, o.LastSeen, o.Requested = true, ago(time.Second), false }, FinishWake},
		{"last seen before the wake began", waking, func(o *Observation) { o.Answering, o.LastSeen = true, ago(21*time.Second) }, None},
		{"last seen before its job can have suspended it", waking, func(o *Observation) {
			o.Answering, o.LastSeen, o.JobCreated, o.Since = true, ago(5*time.Second), ago(46*time.Second), ago(40*time.Second)
		}, None},
		{"seen after its job was over", waking, func(o *Observation) {
			o.Answering, o.LastSeen, o.JobCreated, o.Since = true, ago(time.Second), ago(46*time.Second), ago(40*time.Second)
		}, FinishWake},
		{"kept running last time", awake, func(o *Observation) { o.Suspends = 1 }, None},
		{"kept running last time, the pause is over", awake, func(o *Observation) { o.Suspends, o.QuietFor = 1, 2*time.Minute }, Block},
		{"may still be on its way to sleep", waking, func(o *Observation) {
			o.Answering, o.LastSeen, o.JobCreated = true, ago(time.Second), ago(44*time.Second)
		}, None},
		{"no answer for too long", waking, func(o *Observation) { o.Since = ago(3 * time.Minute) }, WakeFailed},
	} {
		c.mod(&c.o)
		if got := Decide(c.o, tm); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	for n, want := range map[int]time.Duration{0: 0, 1: 2 * time.Minute, 2: 4 * time.Minute, 5: 32 * time.Minute, 6: time.Hour, 60: time.Hour} {
		if got := backoff(n); got != want {
			t.Errorf("backoff(%d) = %s, want %s", n, got, want)
		}
	}
}
