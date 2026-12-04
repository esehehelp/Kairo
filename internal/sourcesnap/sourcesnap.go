package sourcesnap

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

const ListHeader = "path\tbytes\tsha256\tmtime_ns"

type File struct {
	Path   string
	Bytes  string
	SHA256 string
}

var idPattern = regexp.MustCompile(`^src_[0-9a-f]{32}$`)

func ValidID(id string) bool { return idPattern.MatchString(id) }

func Parse(list string) ([]File, error) {
	lines := strings.Split(strings.TrimSuffix(list, "\n"), "\n")
	if len(lines) == 0 || lines[0] != ListHeader {
		return nil, errors.New("not a file list Kairo wrote")
	}
	files := make([]File, 0, len(lines)-1)
	for _, line := range lines[1:] {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 || fields[0] == "" {
			return nil, fmt.Errorf("file list line %q", line)
		}
		files = append(files, File{Path: fields[0], Bytes: fields[1], SHA256: fields[2]})
	}
	return files, nil
}

func ID(list string) (string, error) {
	files, err := Parse(list)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	for _, f := range files {
		fmt.Fprintf(h, "%s\t%s\t%s\n", f.Path, f.Bytes, f.SHA256)
	}
	return "src_" + hex.EncodeToString(h.Sum(nil))[:32], nil
}

type Diff struct {
	Added, Removed, Changed []string
}

func Compare(a, b string) (Diff, error) {
	fa, err := Parse(a)
	if err != nil {
		return Diff{}, err
	}
	fb, err := Parse(b)
	if err != nil {
		return Diff{}, err
	}
	old := make(map[string]File, len(fa))
	for _, f := range fa {
		old[f.Path] = f
	}
	var d Diff
	seen := map[string]bool{}
	for _, f := range fb {
		seen[f.Path] = true
		o, ok := old[f.Path]
		switch {
		case !ok:
			d.Added = append(d.Added, f.Path)
		case o.Bytes != f.Bytes || o.SHA256 != f.SHA256:
			d.Changed = append(d.Changed, f.Path)
		}
	}
	for _, f := range fa {
		if !seen[f.Path] {
			d.Removed = append(d.Removed, f.Path)
		}
	}
	return d, nil
}

func Unescape(p string) string {
	if !strings.Contains(p, `\`) {
		return p
	}
	var b strings.Builder
	for i := 0; i < len(p); i++ {
		if p[i] != '\\' || i+1 == len(p) {
			b.WriteByte(p[i])
			continue
		}
		i++
		switch p[i] {
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		case 'n':
			b.WriteByte('\n')
		default:
			b.WriteByte(p[i])
		}
	}
	return b.String()
}
