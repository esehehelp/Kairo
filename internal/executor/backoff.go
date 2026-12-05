package executor

import "time"

type backoff struct {
	until time.Time
	delay time.Duration
}

type backoffs map[string]backoff

func (b backoffs) waiting(key string, now time.Time) bool {
	return now.Before(b[key].until)
}

func (b backoffs) failed(key string, now time.Time, first, most time.Duration) time.Duration {
	s := b[key]
	s.delay = min(max(2*s.delay, first), most)
	s.until = now.Add(s.delay)
	b[key] = s
	return s.delay
}

func (b backoffs) ok(key string) {
	delete(b, key)
}
