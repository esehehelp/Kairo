package data

import (
	"database/sql"
	"testing"
)

func TestTheBytesToBringAreTheContentsSize(t *testing.T) {
	content := sql.NullInt64{Int64: 113_700_000_000, Valid: true}
	for _, c := range []struct {
		name string
		pack sql.NullInt64
		want int64
	}{
		{"no pack recorded", sql.NullInt64{}, 113_700_000_000},
		{"an identity or a dropped transfer leaves 0", sql.NullInt64{Valid: true}, 113_700_000_000},
		{"a transfer pack of 88.8 GB", sql.NullInt64{Int64: 88_800_000_000, Valid: true}, 113_700_000_000},
	} {
		if got := bringBytes(content, c.pack); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
	if got := bringBytes(sql.NullInt64{}, sql.NullInt64{Int64: 88_800_000_000, Valid: true}); got != 88_800_000_000 {
		t.Errorf("no content size recorded: %d, want the pack's", got)
	}
}
