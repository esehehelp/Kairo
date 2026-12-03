package executor

import (
	"context"
	"strings"
	"testing"
)

func TestTheImageCacheExpiryIsSetOnlyWhenItDiffers(t *testing.T) {
	previous := incusCommand
	t.Cleanup(func() { incusCommand = previous })
	current := "10"
	var sets []string
	incusCommand = func(_ context.Context, _ []byte, args ...string) ([]byte, error) {
		switch strings.Join(args[:2], " ") {
		case "config get":
			return []byte(current + "\n"), nil
		case "config set":
			sets = append(sets, args[3])
			current = args[3]
		}
		return nil, nil
	}
	ctx := context.Background()
	if err := SetImageCacheDays(ctx, 2); err != nil || strings.Join(sets, ",") != "2" {
		t.Fatalf("sets %v %v", sets, err)
	}
	if err := SetImageCacheDays(ctx, 2); err != nil || len(sets) != 1 {
		t.Fatalf("set again though equal: %v %v", sets, err)
	}
}
