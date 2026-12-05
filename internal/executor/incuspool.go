package executor

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

const incusDefaultVolumeSize = 10 << 30

func setPoolVolumeSize(ctx context.Context, gib int, incus func(ctx context.Context, args ...string) ([]byte, error)) error {
	if gib <= 0 {
		return nil
	}
	out, err := incus(ctx, "profile", "device", "get", "default", "root", "pool")
	if err != nil {
		return fmt.Errorf("the default profile's root pool: %w", err)
	}
	pool := strings.TrimSpace(string(out))
	if pool == "" {
		return errors.New("the default profile has no root pool")
	}
	out, err = incus(ctx, "storage", "get", pool, "volume.size")
	if err != nil {
		return fmt.Errorf("pool %s's volume.size: %w", pool, err)
	}
	have := int64(incusDefaultVolumeSize)
	if current := strings.TrimSpace(string(out)); current != "" {
		if have, err = parseSize(current); err != nil {
			return fmt.Errorf("pool %s's volume.size: %w", pool, err)
		}
	}
	want := int64(gib) << 30
	if have >= want {
		return nil
	}
	if _, err := incus(ctx, "storage", "set", pool, "volume.size", fmt.Sprintf("%dGiB", gib)); err != nil {
		return fmt.Errorf("pool %s's volume.size to %d GiB: %w", pool, gib, err)
	}
	return nil
}

func poolTooSmall(err error) error {
	if err == nil {
		return nil
	}
	low := strings.ToLower(err.Error())
	if strings.Contains(low, "run out of disk space") || strings.Contains(low, "volume.size") {
		return fmt.Errorf("the image does not fit in a volume of its incus pool (the pool's volume.size is too small for it; raise volume_size_gib in the executor's configuration): %w", err)
	}
	return err
}
