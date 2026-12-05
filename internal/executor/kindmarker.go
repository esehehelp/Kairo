package executor

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const orphanMarkerAge = 10 * time.Minute

func outerMarkerName(kind dirKind, id string) string { return "." + id + kind.marker }

func outerMarkerID(kind dirKind, name string) (string, bool) {
	rest, ok := strings.CutPrefix(name, ".")
	if !ok {
		return "", false
	}
	id, ok := strings.CutSuffix(rest, kind.marker)
	if !ok || !validScratchID(id) {
		return "", false
	}
	return id, true
}

func readKindMarker(kr *os.Root, kind dirKind, id string) (string, error) {
	outer := outerMarkerName(kind, id)
	named, err := readMarkerOf(kr, outer)
	if err == nil || !errors.Is(err, fs.ErrNotExist) {
		return named, err
	}
	ar, err := openPlainDir(kr, id)
	if err != nil {
		return "", err
	}
	named, err = readMarkerOf(ar, kind.marker)
	ar.Close()
	if err != nil || named != id {
		return named, err
	}
	if err = writeMarkerOf(kr, outer, id); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("take over the marker of %s: %w", filepath.Join(kr.Name(), id), err)
	}
	return readMarkerOf(kr, outer)
}

func writeKindMarkers(kr, ar *os.Root, kind dirKind, id string) error {
	if err := writeMarkerOf(ar, kind.marker, id); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return writeOuterMarker(kr, kind, id)
}

func writeOuterMarker(kr *os.Root, kind dirKind, id string) error {
	outer := outerMarkerName(kind, id)
	err := writeMarkerOf(kr, outer, id)
	if errors.Is(err, fs.ErrExist) {
		named, rerr := readMarkerOf(kr, outer)
		if rerr != nil {
			return rerr
		}
		if named != id {
			return fmt.Errorf("%w: %s names %q, not %q", errScratchMarker, filepath.Join(kr.Name(), outer), named, id)
		}
		return nil
	}
	return err
}

func removeOuterMarker(kr *os.Root, kind dirKind, id string) error {
	if err := kr.Remove(outerMarkerName(kind, id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func removeOrphanMarker(kr *os.Root, kind dirKind, name string, now time.Time) bool {
	if markerTemp(name) && strings.HasPrefix(name, ".") {
		fi, err := kr.Lstat(name)
		if err != nil || isLink(fi) || !fi.Mode().IsRegular() || now.Sub(fi.ModTime()) < orphanMarkerAge {
			return false
		}
		return kr.Remove(name) == nil
	}
	id, ok := outerMarkerID(kind, name)
	if !ok {
		return false
	}
	fi, err := kr.Lstat(name)
	if err != nil || isLink(fi) || !fi.Mode().IsRegular() || now.Sub(fi.ModTime()) < orphanMarkerAge {
		return false
	}
	for _, held := range []string{id, id + deletingSuffix} {
		if _, err := kr.Lstat(held); !errors.Is(err, fs.ErrNotExist) {
			return false
		}
	}
	return kr.Remove(name) == nil
}
