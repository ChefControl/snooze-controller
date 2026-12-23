package controller

import "time"

// State is the value of the snooze/state node label.
type State string

const (
	Awake    State = "awake"
	Snoozing State = "snoozing"
	Waking   State = "waking"
)

// Observation is everything the controller knows about one node at one tick.
// It is read from the API and Traefik; Decide never touches either.
type Observation struct {
	Now              time.Time
	State            State
	Since            time.Time     // when the node entered State (annotation snooze/since)
	Enabled          bool          // label snooze/enabled == "true"
	NodeAnswering    bool          // Ready and its kubelet Lease renewed recently
	SilentFor        time.Duration // how long the controller has seen it not answering; 0 while it answers
	After            time.Duration
	InStayAwake      bool
	OtherJobsRunning int // Job pods on the node outside snooze-system
	MetricsOK        bool
	OpenConns        int
	LastActivity     time.Time
	WakeWanted       bool // a request that may wake the node arrived after Since
	JobExists        bool
	JobCreated       time.Time
	Marked           bool // MaintenanceInProgress=True: the controller's own sign that it suspended the node
	ProbeOK          bool // only read when NeedsProbe is true
}

// Timing holds the controller settings that drive transitions.
type Timing struct {
	Settle   time.Duration // a wake counts only this long after the Snooze Job was created
	Deadline time.Duration // waking gives up after this
	Recovery time.Duration // a snoozing node still answering this long after its Job was created is awake
	Offline  time.Duration // an awake node silent for this long is down, whatever its label says
}

type Action int

const (
	None         Action = iota
	StartSnooze         // awake -> snoozing
	StartWake           // snoozing -> waking
	ResendWake          // waking: send another packet (the loop throttles it)
	FinishWake          // waking -> awake
	Recover             // snoozing -> awake: the node never slept, or woke on its own
	WakeFailed          // waking -> snoozing
	Repair              // labelled awake and answering, but a snooze was never undone: undo it now
	MarkSnoozing        // labelled awake but asleep or powered off: correct the label
)

func (a Action) String() string {
	return [...]string{"None", "StartSnooze", "StartWake", "ResendWake", "FinishWake", "Recover", "WakeFailed", "Repair", "MarkSnoozing"}[a]
}

func settled(o Observation, t Timing) bool {
	return !o.JobExists || o.Now.Sub(o.JobCreated) >= t.Settle
}

func recoverable(o Observation, t Timing) bool {
	return o.NodeAnswering && (!o.JobExists || o.Now.Sub(o.JobCreated) >= t.Recovery)
}

// NeedsProbe says whether Decide will read ProbeOK, so the loop only runs the
// (slow) 1-token generation when it matters.
func NeedsProbe(o Observation, t Timing) bool {
	switch o.State {
	case Snoozing:
		return !o.WakeWanted && recoverable(o, t)
	case Waking:
		return o.NodeAnswering && settled(o, t)
	}
	return false
}

// Decide is the whole state machine. Every state has a way back to awake.
func Decide(o Observation, t Timing) Action {
	switch o.State {
	case Snoozing:
		if o.WakeWanted {
			return StartWake
		}
		if recoverable(o, t) && o.ProbeOK {
			return Recover
		}
		return None
	case Waking:
		if o.NodeAnswering && settled(o, t) && o.ProbeOK {
			return FinishWake
		}
		if o.Now.Sub(o.Since) >= t.Deadline {
			return WakeFailed
		}
		return ResendWake
	default: // awake, or a missing or unknown label
		// Labelled awake, yet the Snooze Job or the maintenance condition is still there. The label
		// was changed behind the controller's back (by hand, or by an agent re-applying node labels
		// at boot), so the snooze was never undone and the node may still be cordoned.
		if o.JobExists || o.Marked {
			if o.NodeAnswering {
				return Repair
			}
			return MarkSnoozing
		}
		// Powered off, crashed or suspended by someone else. Short gaps (a reboot, a kubelet restart)
		// are left alone; after that the label must say what is true, or no request would wake it.
		if !o.NodeAnswering && o.SilentFor >= t.Offline {
			return MarkSnoozing
		}
		if !o.Enabled || !o.NodeAnswering || o.InStayAwake || o.OtherJobsRunning > 0 || !o.MetricsOK || o.OpenConns > 0 {
			return None
		}
		if o.Now.Sub(o.LastActivity) >= o.After {
			return StartSnooze
		}
		return None
	}
}
