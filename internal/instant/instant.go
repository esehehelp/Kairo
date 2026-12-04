package instant

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type Instant string

func (i *Instant) UnmarshalTOML(value any) error {
	switch v := value.(type) {
	case time.Time:
		if name := v.Location().String(); strings.HasSuffix(name, "-local") {
			return fmt.Errorf("time %s has no offset: write it with one (for example %s+09:00)", v.Format("2006-01-02T15:04:05"), v.Format("2006-01-02T15:04:05"))
		}
		*i = Instant(v.Truncate(time.Second).Format(time.RFC3339))
		return nil
	case string:
		normalized, err := Normalize(v)
		if err != nil {
			return err
		}
		*i = Instant(normalized)
		return nil
	default:
		return fmt.Errorf("a time must be an offset date-time, not %T", value)
	}
}

func Normalize(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return "", fmt.Errorf("time %q must be RFC 3339 with an offset (for example 2026-11-08T06:50:00+09:00)", value)
	}
	return t.Truncate(time.Second).Format(time.RFC3339), nil
}

func (i Instant) Time() (time.Time, bool) {
	return Parse(string(i))
}

func Parse(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, value)
	return t, err == nil
}

func CheckOrder(notBefore, startBy, finishBy string) error {
	nb, hasNB := Parse(notBefore)
	sb, hasSB := Parse(startBy)
	fb, hasFB := Parse(finishBy)
	switch {
	case hasNB && hasSB && sb.Before(nb):
		return errors.New("start_by is before not_before")
	case hasNB && hasFB && !fb.After(nb):
		return errors.New("finish_by is not after not_before")
	case hasSB && hasFB && fb.Before(sb):
		return errors.New("finish_by is before start_by")
	}
	return nil
}
