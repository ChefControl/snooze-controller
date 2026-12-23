package controller

import (
	"testing"
	"time"
)

var tm = Timing{Settle: 45 * time.Second, Deadline: 3 * time.Minute, Recovery: 2 * time.Minute, Offline: time.Minute}
var t0 = time.Date(2026, 12, 12, 3, 0, 0, 0, time.UTC)

func awakeIdle() Observation {
	return Observation{Now: t0, State: Awake, Enabled: true, NodeAnswering: true, After: 20 * time.Minute,
		MetricsOK: true, LastActivity: t0.Add(-21 * time.Minute)}
}

func TestAwake(t *testing.T) {
	cases := []struct {
		name string
		mod  func(*Observation)
		want Action
	}{
		{"idle long enough", func(o *Observation) {}, StartSnooze},
		{"recent activity", func(o *Observation) { o.LastActivity = t0.Add(-5 * time.Minute) }, None},
		{"open connection", func(o *Observation) { o.OpenConns = 1 }, None},
		{"switched off", func(o *Observation) { o.Enabled = false }, None},
		{"silent briefly (reboot)", func(o *Observation) { o.NodeAnswering, o.SilentFor = false, 59*time.Second }, None},
		{"silent too long (powered off, Windows)", func(o *Observation) { o.NodeAnswering, o.SilentFor = false, time.Minute }, MarkSnoozing},
		{"powered off while switched off", func(o *Observation) {
			o.Enabled, o.NodeAnswering, o.SilentFor = false, false, time.Minute
		}, MarkSnoozing},
		{"stay-awake window", func(o *Observation) { o.InStayAwake = true }, None},
		{"job running", func(o *Observation) { o.OtherJobsRunning = 1 }, None},
		{"metrics down", func(o *Observation) { o.MetricsOK = false }, None},
		{"leftover snooze job", func(o *Observation) { o.JobExists = true }, Repair},
		{"leftover maintenance condition", func(o *Observation) { o.Marked = true }, Repair},
		// Labelled awake by an agent re-applying node labels at boot, before the node is Ready.
		{"leftover snooze, not answering", func(o *Observation) { o.JobExists, o.Marked, o.NodeAnswering = true, true, false }, MarkSnoozing},
		{"leftover snooze, switched off", func(o *Observation) { o.JobExists, o.Marked, o.Enabled = true, true, false }, Repair},
		{"no label yet", func(o *Observation) { o.State = "" }, StartSnooze},
	}
	for _, c := range cases {
		o := awakeIdle()
		c.mod(&o)
		if got := Decide(o, tm); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func snoozing() Observation {
	return Observation{Now: t0, State: Snoozing, Since: t0.Add(-10 * time.Minute), Enabled: true,
		JobExists: true, JobCreated: t0.Add(-10 * time.Minute)}
}

func TestSnoozing(t *testing.T) {
	o := snoozing()
	if got := Decide(o, tm); got != None {
		t.Errorf("asleep: got %v", got)
	}
	o.WakeWanted = true
	if got := Decide(o, tm); got != StartWake {
		t.Errorf("request: got %v", got)
	}
	// Crash after the label but before the Job: the node is still answering.
	o = snoozing()
	o.JobExists = false
	o.NodeAnswering = true
	if !NeedsProbe(o, tm) {
		t.Error("crash recovery should probe")
	}
	o.ProbeOK = true
	if got := Decide(o, tm); got != Recover {
		t.Errorf("crash before job: got %v", got)
	}
	// Job just created, node still looks Ready: give it time to sleep.
	o = snoozing()
	o.JobCreated = t0.Add(-30 * time.Second)
	o.NodeAnswering = true
	o.ProbeOK = true
	if got := Decide(o, tm); got != None {
		t.Errorf("fresh job: got %v", got)
	}
	// Suspend refused or power button: still answering after the recovery time.
	o.JobCreated = t0.Add(-3 * time.Minute)
	if got := Decide(o, tm); got != Recover {
		t.Errorf("never slept: got %v", got)
	}
	o.ProbeOK = false
	if got := Decide(o, tm); got != None {
		t.Errorf("answering but probe fails: got %v", got)
	}
}

func waking() Observation {
	return Observation{Now: t0, State: Waking, Since: t0.Add(-20 * time.Second),
		JobExists: true, JobCreated: t0.Add(-10 * time.Minute)}
}

func TestWaking(t *testing.T) {
	o := waking()
	if got := Decide(o, tm); got != ResendWake {
		t.Errorf("still asleep: got %v", got)
	}
	o.NodeAnswering = true
	if got := Decide(o, tm); got != ResendWake {
		t.Errorf("answering, probe not passed: got %v", got)
	}
	o.ProbeOK = true
	if got := Decide(o, tm); got != FinishWake {
		t.Errorf("woke: got %v", got)
	}
	// A request seconds after the snooze started: the node may not be asleep yet.
	o = waking()
	o.JobCreated = t0.Add(-10 * time.Second)
	o.NodeAnswering, o.ProbeOK = true, true
	if NeedsProbe(o, tm) || Decide(o, tm) != ResendWake {
		t.Errorf("before settle: should keep resending")
	}
	o = waking()
	o.Since = t0.Add(-3 * time.Minute)
	if got := Decide(o, tm); got != WakeFailed {
		t.Errorf("deadline: got %v", got)
	}
}
