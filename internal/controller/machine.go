package controller

import (
	"time"

	"snooze/controller/internal/api"
)

// State is the value of the snooze/state node label. It says what the machine is doing, and nothing
// about whether the pods on it are healthy.
type State string

const (
	Awake    State = api.StateAwake
	Snoozing State = api.StateSnoozing
	Waking   State = api.StateWaking
)

// Observation is everything the controller knows about one machine on one pass.
// It is read from the API; Decide never touches it.
type Observation struct {
	Now        time.Time
	State      State
	Since      time.Time     // when the machine entered State (annotation snooze/since)
	Enabled    bool          // label snooze/enabled == "true"
	Answering  bool          // Ready and its kubelet Lease renewed recently
	LastSeen   time.Time     // when its kubelet Lease was last renewed
	SilentFor  time.Duration // how long the controller has seen it not answering; 0 while it answers
	Requested  bool          // at least one wake request names it
	QuietFor   time.Duration // how long none has
	Occupied   bool          // something of snooze's own still runs on it; it never sleeps through that
	Failures   int           // failed wakes in a row
	RetryAt    time.Time     // after a failed wake, when to try again; zero: at once
	CannotWake string        // why it can't be woken right now; empty if it can
	NoRelay    bool          // that reason is a missing relay, which can come back by itself
	Blocked    bool          // new work is held off while the controller makes sure nothing needs it
	BlockedFor time.Duration
	JobExists  bool
	JobCreated time.Time
	Slept      bool // it was seen silent since it was told to suspend
	Suspends   int  // how often in a row it was told to suspend and kept running
	Marked     bool // MaintenanceInProgress=True: the controller's own sign that it suspended the machine
}

// Timing holds the controller settings that drive transitions.
type Timing struct {
	Grace    time.Duration // a machine sleeps after this long without a wake request
	Block    time.Duration // new work is held off for at least this long before the last checks
	Settle   time.Duration // a wake counts only if the machine reported this long after the Snooze Job was created
	Deadline time.Duration // waking gives up after this
	Recovery time.Duration // a snoozing machine still answering this long after its Job was created is awake
	Offline  time.Duration // an awake machine silent for this long is down, whatever its label says
}

type Action int

const (
	None         Action = iota
	Block               // hold off new work, before asking one last time whether anything needs it
	Unblock             // something turned up, or it could not be woken again: stay awake
	StartSnooze         // awake -> snoozing
	StartWake           // snoozing -> waking
	FinishWake          // waking -> awake
	Recover             // snoozing -> awake: the machine never slept, or woke on its own
	WakeFailed          // waking -> snoozing
	Repair              // labelled awake and answering, but a snooze was never undone: undo it now
	MarkSnoozing        // labelled awake but asleep or powered off: correct the label
)

func (a Action) String() string {
	return [...]string{"None", "Block", "Unblock", "StartSnooze", "StartWake", "FinishWake", "Recover", "WakeFailed", "Repair", "MarkSnoozing"}[a]
}

// Decide is the whole state machine: a machine is awake while at least one wake request names it.
// Every state has a way back to awake.
func Decide(o Observation, t Timing) Action {
	switch o.State {
	case Snoozing:
		if o.Answering && (!o.JobExists || o.Now.Sub(o.JobCreated) >= t.Recovery) {
			return Recover
		}
		if o.Requested && o.CannotWake == "" && !o.Now.Before(o.RetryAt) {
			return StartWake
		}
		return None
	case Waking:
		// It must have reported in since the wake began: a Lease from just before it slept looks
		// fresh too. And that report must be later than its Job can still have suspended it.
		if o.Answering && o.LastSeen.After(o.Since) && (!o.JobExists || o.LastSeen.Sub(o.JobCreated) >= t.Settle) {
			return FinishWake
		}
		if o.Now.Sub(o.Since) >= t.Deadline {
			return WakeFailed
		}
		return None
	default: // awake, or a missing or unknown label
		// Labelled awake, yet the Snooze Job or the maintenance condition is still there. The label
		// was changed behind the controller's back (by hand, or by an agent re-applying node labels
		// at boot), so the snooze was never undone and the node may still be cordoned.
		if o.JobExists || o.Marked {
			if o.Answering {
				return Repair
			}
			return MarkSnoozing
		}
		// Powered off, crashed or suspended by someone else. Short gaps (a reboot, a kubelet restart)
		// are left alone; after that the label must say what is true, or no request would wake it.
		if !o.Answering {
			if o.SilentFor >= t.Offline {
				return MarkSnoozing
			}
			return None
		}
		// A machine that can't be woken again never sleeps.
		free := o.Enabled && !o.Requested && !o.Occupied && o.CannotWake == ""
		switch {
		case o.Blocked && !free:
			return Unblock
		case o.Blocked && o.BlockedFor >= t.Block:
			return StartSnooze // everything was asked again since the block, and nothing turned up
		case !o.Blocked && free && o.QuietFor >= max(t.Grace, backoff(o.Suspends)):
			return Block
		}
		return None
	}
}

// backoff is the pause after the nth failed wake or suspend in a row: 2, 4, 8 minutes and so on, up to an hour.
func backoff(failures int) time.Duration {
	if failures <= 0 {
		return 0
	}
	return min(time.Minute<<min(failures, 6), time.Hour)
}
