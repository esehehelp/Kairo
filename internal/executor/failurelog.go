package executor

import "time"

const (
	failureSaidAgainAfter = time.Minute
	failureSaidAgainEvery = 10 * time.Minute
)

type failureLog struct {
	text  string
	said  time.Time
	since time.Time
}

func (f *failureLog) failed(now time.Time, err error) bool {
	text := err.Error()
	if f.since.IsZero() {
		f.since = now
	}
	switch {
	case f.text == "":
	case text != f.text && now.Sub(f.said) >= failureSaidAgainAfter:
	case now.Sub(f.said) >= failureSaidAgainEvery:
	default:
		return false
	}
	f.text, f.said = text, now
	return true
}

func (f *failureLog) failedFor(now time.Time) string {
	return now.Sub(f.since).Round(time.Second).String()
}

func (f *failureLog) recovered(now time.Time) (time.Duration, bool) {
	if f.since.IsZero() {
		return 0, false
	}
	took := now.Sub(f.since)
	*f = failureLog{}
	return took, true
}

func (e *Local) stepEnded(f *failureLog, message string, err error) {
	now := time.Now()
	if err == nil {
		f.recovered(now)
		return
	}
	if f.failed(now, err) {
		e.Logger.Warn(message, "executor_id", e.ID, "failed_for", f.failedFor(now), "error", err)
	}
}

func (e *Local) tickEnded(err error) {
	now := time.Now()
	if err == nil {
		if took, was := e.tickFailure.recovered(now); was {
			e.Logger.Info("executor ticks again", "executor_id", e.ID, "failed_for", took.Round(time.Second).String())
		}
		return
	}
	if e.tickFailure.failed(now, err) {
		e.Logger.Error("executor tick failed", "executor_id", e.ID, "failed_for", e.tickFailure.failedFor(now), "error", err)
	}
}
