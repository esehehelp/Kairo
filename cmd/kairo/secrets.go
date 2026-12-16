package main

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	add := func(root *os.Root, rel, shown, name string, found os.FileInfo) error {
		var body []byte
		var err error
		if found != nil {
			body, err = readLstatted(root, rel, shown, found)
		} else {
			body, err = readSecretFile(root, rel, shown)
		}
		if err != nil {
			return err
		}
		if _, dup := files[name]; dup {
			return fmt.Errorf("two files are named %s", name)
		}
		files[name] = body
		return nil
	}
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			if !info.Mode().IsRegular() {
				return nil, fmt.Errorf("%s is no regular file", p)
			}
			root, err := os.OpenRoot(filepath.Dir(p))
			if err != nil {
				return nil, err
			}
			err = add(root, filepath.Base(p), p, filepath.Base(p), info)
			root.Close()
			if err != nil {
				return nil, err
			}
			continue
		}
		root, err := openFoundDir(p, info)
		if err != nil {
			return nil, err
		}
		err = fs.WalkDir(root.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			return add(root, filepath.FromSlash(rel), filepath.Join(p, filepath.FromSlash(rel)), rel, nil)
		})
		root.Close()
		if err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, errors.New("no files: give --file FILE or a directory of files")
	}
	return files, nil
}

func openFoundDir(p string, found os.FileInfo) (*os.Root, error) {
	root, err := os.OpenRoot(p)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err == nil && !os.SameFile(found, opened) {
		err = fmt.Errorf("%s changed while it was read", p)
	}
	if err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func readSecretFile(root *os.Root, rel, shown string) ([]byte, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is no regular file", shown)
	}
	return readLstatted(root, rel, shown, info)
}

func readLstatted(root *os.Root, rel, shown string, info os.FileInfo) ([]byte, error) {
	f, err := root.OpenFile(rel, os.O_RDONLY|secretOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return nil, fmt.Errorf("%s changed while it was read", shown)
	}
	return io.ReadAll(f)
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
