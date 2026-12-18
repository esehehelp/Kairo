package incusproject

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var Name string

var valid = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`)

func Valid(p string) error {
	if !valid.MatchString(p) {
		return fmt.Errorf("incus project %q: a letter or digit, then letters, digits, '_' or '-' (63 at most)", p)
	}
	return nil
}

var scoped = map[string]bool{
	"init": true, "launch": true, "start": true, "stop": true, "restart": true, "delete": true, "list": true,
	"exec": true, "rename": true, "image": true, "images": true, "info": true, "file": true,
}

func Args(project string, args []string) []string {
	if project == "" || len(args) == 0 {
		return args
	}
	if args[0] == "query" {
		out := append([]string(nil), args...)
		for i := 1; i < len(out); i++ {
			if strings.HasPrefix(out[i], "/") {
				out[i] = Query(project, out[i])
				break
			}
		}
		return out
	}
	if !scoped[args[0]] {
		return args
	}
	return append([]string{"--project", project}, args...)
}

func Query(project, path string) string {
	if project == "" {
		return path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + "project=" + url.QueryEscape(project)
}
