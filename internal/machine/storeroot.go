package machine

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode"
)

func StoreRootKey(root string) string {
	p := strings.ReplaceAll(root, `\`, "/")
	drive := ""
	switch {
	case len(p) >= 2 && p[1] == ':' && isDriveLetter(p[0]):
		drive, p = p[:1], p[2:]
	}
	p = path.Clean("/" + p)
	if drive != "" {
		return strings.ToLower(drive + ":" + p)
	}
	return p
}

func isDriveLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }

func PathUnder(p, root string) bool {
	k, r := StoreRootKey(p), StoreRootKey(root)
	return k == r || strings.HasPrefix(k, strings.TrimSuffix(r, "/")+"/")
}

func RebasePath(p, from, to string) (string, bool) {
	if !PathUnder(p, from) {
		return "", false
	}
	below := func(q string) []string {
		var out []string
		for _, name := range strings.Split(strings.ReplaceAll(q, `\`, "/"), "/") {
			if name != "" && name != "." {
				out = append(out, name)
			}
		}
		return out
	}
	rest := below(p)[len(below(from)):]
	sep := "/"
	if strings.Contains(p, `\`) {
		sep = `\`
	}
	out := strings.TrimRight(to, `/\`)
	if sep == `\` {
		out = strings.ReplaceAll(out, "/", `\`)
	}
	if len(rest) == 0 {
		return out, true
	}
	return out + sep + strings.Join(rest, sep), true
}

func RootsOverlap(a, b string) bool { return PathUnder(a, b) || PathUnder(b, a) }

func ScratchIDValid(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func IsScratchDir(p, root, attemptID string) bool {
	return ScratchIDValid(attemptID) && StoreRootIsAbsolute(p) && StoreRootIsAbsolute(root) &&
		StoreRootKey(p) == StoreRootKey(strings.TrimRight(root, `/\`)+"/scratch/"+attemptID)
}

func IsOutputDir(p, root, runID string) bool {
	return ScratchIDValid(runID) && StoreRootIsAbsolute(p) && StoreRootIsAbsolute(root) &&
		StoreRootKey(p) == StoreRootKey(strings.TrimRight(root, `/\`)+"/outputs/"+runID)
}

func IsPackPath(p, root, objectID, suffix string) bool {
	return ScratchIDValid(objectID) && StoreRootIsAbsolute(p) && StoreRootIsAbsolute(root) &&
		StoreRootKey(p) == StoreRootKey(strings.TrimRight(root, `/\`)+"/packs/"+objectID+".tar.zst"+suffix)
}

func IsObjectPath(p, root, month, objectID, suffix string) bool {
	return ValidMonth(month) && ScratchIDValid(objectID) && StoreRootIsAbsolute(p) && StoreRootIsAbsolute(root) &&
		StoreRootKey(p) == StoreRootKey(strings.TrimRight(root, `/\`)+"/objects/"+month+"/"+objectID+".tar.zst"+suffix)
}

func ValidMonth(month string) bool {
	if len(month) != 6 {
		return false
	}
	for _, r := range month {
		if r < '0' || r > '9' {
			return false
		}
	}
	return month[4:] >= "01" && month[4:] <= "12"
}

func checkStoreRoot(root string) error {
	switch {
	case strings.TrimSpace(root) != root || !StoreRootIsAbsolute(root):
		return fmt.Errorf("root %q is not an absolute path", root)
	case slices.Contains(strings.Split(strings.ReplaceAll(root, `\`, "/"), "/"), ".."):
		return fmt.Errorf("root %q contains ..", root)
	case strings.ContainsFunc(root, unicode.IsControl):
		return fmt.Errorf("root %q contains a control character", root)
	}
	if strings.HasPrefix(root, "/") {
		if strings.ContainsFunc(root, func(r rune) bool { return unicode.IsSpace(r) || r == '\\' }) {
			return fmt.Errorf("root %q contains whitespace or a backslash", root)
		}
		return nil
	}
	for _, name := range strings.Split(strings.ReplaceAll(root[2:], `\`, "/"), "/") {
		switch {
		case name == "" || name == ".":
		case strings.ContainsAny(name, `:*?"<>|~`):
			return fmt.Errorf("root %q has a name Windows reads as another (%q: one of :*?\"<>|~)", root, name)
		case strings.HasSuffix(name, ".") || strings.HasSuffix(name, " "):
			return fmt.Errorf("root %q has a name ending in a dot or a space (%q), which Windows drops", root, name)
		}
	}
	return nil
}

func CheckDataPath(p string) error {
	if err := checkStoreRoot(p); err != nil {
		return err
	}
	if k := StoreRootKey(p); k == "/" || len(k) == 3 && k[1] == ':' && k[2] == '/' {
		return fmt.Errorf("path %q is a filesystem's root", p)
	}
	return nil
}
