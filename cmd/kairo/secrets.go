package main

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"kairo/internal/store"
)

func secretFiles(paths []string) (map[string][]byte, error) {
	files := map[string][]byte{}
	add := func(p, name string) error {
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is no regular file", p)
		}
		if _, dup := files[name]; dup {
			return fmt.Errorf("two files are named %s", name)
		}
		body, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		files[name] = body
		return nil
	}
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			if err := add(p, filepath.Base(p)); err != nil {
				return nil, err
			}
			continue
		}
		root := p
		err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			return add(path, filepath.ToSlash(rel))
		})
		if err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, errors.New("no files: give --file FILE or a directory of files")
	}
	return files, nil
}

func secretTarFiles(r io.Reader) (map[string][]byte, error) {
	files := map[string][]byte{}
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read the tar stream: %w", err)
		}
		name := strings.TrimPrefix(h.Name, "./")
		switch h.Typeflag {
		case tar.TypeDir:
			continue
		case tar.TypeReg:
		default:
			return nil, fmt.Errorf("%s in the tar stream is no regular file", h.Name)
		}
		if name == "" || strings.HasPrefix(name, "/") || slices.Contains(strings.Split(name, "/"), "..") {
			return nil, fmt.Errorf("%s in the tar stream is outside the secret", h.Name)
		}
		if _, dup := files[name]; dup {
			return nil, fmt.Errorf("two files are named %s", name)
		}
		body, err := io.ReadAll(io.LimitReader(tr, 2<<20))
		if err != nil {
			return nil, err
		}
		files[name] = body
	}
	if len(files) == 0 {
		return nil, errors.New("the tar stream holds no files")
	}
	return files, nil
}

func secretPut(args []string) error {
	fs := newFlags("secret put")
	api := apiFlag(fs)
	var paths stringList
	fs.Var(&paths, "file", "a file of the secret, or a directory whose files it is (repeatable); each is /kairo/secrets/NAME/<its name> in the container")
	tarFrom := fs.String("tar", "", "read the secret's files from a tar stream (- for stdin), e.g. ssh host tar -C DIR -cf - . | kairo secret put --tar - ...; nothing is written to this machine's disk")
	projects := fs.String("projects", "", "the projects that may use it, comma-separated")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("secret put needs NAME")
	}
	if strings.TrimSpace(*projects) == "" {
		return usageError("secret put needs --projects")
	}
	var files map[string][]byte
	switch {
	case *tarFrom != "" && len(paths) > 0:
		return usageError("secret put takes --file or --tar, not both")
	case *tarFrom == "-":
		files, err = secretTarFiles(os.Stdin)
	case *tarFrom != "":
		var f *os.File
		if f, err = os.Open(*tarFrom); err == nil {
			files, err = secretTarFiles(f)
			f.Close()
		}
	default:
		files, err = secretFiles(paths)
	}
	if err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/secrets", map[string]any{"name": positional[0], "projects": strings.Split(*projects, ","), "files": files})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not hold secrets: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var sec store.Secret
	if err := json.Unmarshal(payload, &sec); err != nil {
		return fmt.Errorf("decode the secret: %w", err)
	}
	fmt.Printf("secret %s: %d files, %d bytes, for %s\n", sec.Name, sec.Files, sec.Bytes, strings.Join(sec.Projects, ", "))
	return nil
}

func secretList(args []string) error {
	fs := newFlags("secret list")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the daemon's response")
	if _, err := parseFlags(fs, args); err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodGet, "/api/secrets", nil)
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not hold secrets: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var body struct {
		Secrets []store.Secret `json:"secrets"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("decode the secrets: %w", err)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tPROJECTS\tFILES\tBYTES\tUPDATED\tBY")
	for _, sec := range body.Secrets {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\t%s\n", sec.Name, strings.Join(sec.Projects, ","), sec.Files, sec.Bytes, sec.UpdatedAt, sec.UpdatedBy)
	}
	return w.Flush()
}

func secretRemove(args []string) error {
	fs := newFlags("secret remove")
	api := apiFlag(fs)
	names, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return usageError("secret remove needs NAME")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, err := client.call(http.MethodDelete, "/api/secrets/"+url.PathEscape(name), nil); err != nil {
			if routeMissing(err) {
				return fmt.Errorf("the daemon does not hold secrets: %s", olderDaemonHint())
			}
			return err
		}
		fmt.Printf("secret %s removed\n", name)
	}
	return nil
}
