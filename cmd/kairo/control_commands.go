package main

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"kairo/internal/dumpdelta"
	"kairo/internal/tlsutil"
)

func controlSnapshot(args []string) error {
	fs := newFlags("control snapshot")
	api := apiFlag(fs)
	out := fs.String("out", "", "directory to write the snapshot to (default: $KAIRO_OUTPUT_DIR, else here)")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("control snapshot takes no arguments")
	}
	attemptToken := os.Getenv("KAIRO_ATTEMPT_TOKEN")
	inAttempt := attemptToken != "" && os.Getenv("KAIRO_API_URL") != "" && *api == ""
	dir := *out
	if dir == "" {
		dir = os.Getenv("KAIRO_OUTPUT_DIR")
	}
	if dir == "" {
		if inAttempt {
			return errors.New("this attempt has no output directory (KAIRO_OUTPUT_DIR): its executor serves no volatile store")
		}
		dir = "."
	}
	var base, token, path string
	var client *http.Client
	if inAttempt {
		var caPEM []byte
		if caEnv := os.Getenv("KAIRO_API_CA"); strings.TrimSpace(caEnv) != "" {
			if caPEM, err = tlsutil.CAFromEnv(caEnv); err != nil {
				return fmt.Errorf("KAIRO_API_CA: %w", err)
			}
		}
		tlsConfig, err := tlsutil.ClientConfig(caPEM)
		if err != nil {
			return fmt.Errorf("Kairo CA: %w", err)
		}
		base, token, path = strings.TrimRight(os.Getenv("KAIRO_API_URL"), "/"), attemptToken, "/api/worker/control-snapshot"
		client = &http.Client{Transport: &http.Transport{Proxy: nil, TLSClientConfig: tlsConfig}}
	} else {
		c, err := newAPIClient(*api)
		if err != nil {
			return err
		}
		base, token, path = c.baseURL, c.token, "/api/control/snapshot"
		transport := c.http.Transport
		client = &http.Client{Transport: transport}
	}
	client.Timeout = time.Hour
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	target, err := url.JoinPath(base, path)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("control snapshot: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	part := resp.Header.Get("X-Kairo-Snapshot")
	sources := part == "sources"
	prefix := "kairo-control-"
	if sources {
		prefix = "kairo-sources-"
	}
	name := filepath.Join(dir, prefix+time.Now().UTC().Format("20060102T150405Z")+".tar")
	f, err := os.Create(name + ".partial")
	if err != nil {
		return err
	}
	n, err := io.Copy(f, resp.Body)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = checkControlSnapshot(name+".partial", part)
	}
	if err != nil {
		_ = os.Remove(name + ".partial")
		return err
	}
	if err = os.Rename(name+".partial", name); err != nil {
		return err
	}
	fmt.Printf("%s (%d bytes)\n", name, n)
	return nil
}

func checkControlSnapshot(p, part string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	dump := int64(-1)
	var index []string
	indexed := false
	held := map[string]bool{}
	var recipe *dumpdelta.Recipe
	newBytes := int64(-1)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("the snapshot is cut short or damaged: %w", err)
		}
		held[h.Name] = true
		switch h.Name {
		case "kairo.dump":
			dump = h.Size
		case "kairo.dump.recipe":
			r, err := dumpdelta.ReadRecipe(io.LimitReader(tr, 64<<20))
			if err != nil {
				return fmt.Errorf("the snapshot's dump recipe: %w", err)
			}
			recipe = &r
		case "kairo.dump.new":
			newBytes = h.Size
		case "sources/INDEX":
			body, err := io.ReadAll(io.LimitReader(tr, 16<<20))
			if err != nil {
				return fmt.Errorf("the snapshot is cut short: %w", err)
			}
			index, indexed = strings.Fields(string(body)), true
		}
		if _, err = io.Copy(io.Discard, tr); err != nil {
			return fmt.Errorf("the snapshot is cut short: %w", err)
		}
	}
	switch part {
	case "delta":
		if recipe == nil || !held["kairo.dump.base"] || newBytes != recipe.NewBytes {
			return fmt.Errorf("the snapshot's dump delta is not whole (recipe %v, base %v, %d new bytes)", recipe != nil, held["kairo.dump.base"], newBytes)
		}
		return nil
	case "sources":
	default:
		if dump <= 0 {
			return errors.New("the snapshot holds no database dump")
		}
		return nil
	}
	if !indexed {
		return errors.New("the snapshot of the code holds no index (sources/INDEX): it was not written whole")
	}
	for _, id := range index {
		for _, name := range []string{"sources/" + id + ".tar.zst", "sources/" + id + ".tar.zst.files.tsv"} {
			if !held[name] {
				return fmt.Errorf("the snapshot of the code lacks %s, which its index names", name)
			}
		}
	}
	return nil
}

func daemonTempDirectory(root, listen string, logger *slog.Logger) string {
	prefix := "kairo-daemon-"
	if _, port, err := net.SplitHostPort(listen); err == nil && port != "" {
		prefix += port + "-"
	}
	earlier, err := filepath.Glob(filepath.Join(root, prefix+"*"))
	if err != nil {
		logger.Warn("temporary directories of earlier daemons not looked for", "directory", root, "error", err)
	}
	for _, p := range earlier {
		if err := os.RemoveAll(p); err != nil {
			logger.Warn("a temporary directory of an earlier daemon not removed", "path", p, "error", err)
		}
	}
	dir, err := os.MkdirTemp(root, prefix)
	if err != nil {
		logger.Warn("control snapshots keep their temporary files in the system's temporary directory", "error", err)
		return ""
	}
	return dir
}

func pgDumpTo(ctx context.Context, pgDump, dsn string, w io.Writer) error {
	env := os.Environ()
	if u, err := url.Parse(dsn); err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") && u.User != nil {
		if password, ok := u.User.Password(); ok {
			env = append(env, "PGPASSWORD="+password)
			u.User = url.User(u.User.Username())
			dsn = u.String()
		}
	}
	cmd := exec.CommandContext(ctx, pgDump, "-Fc", "-Z0", "--dbname="+dsn)
	cmd.Env, cmd.Stdout = env, w
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w: %s", pgDump, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func controlRebuildDump(args []string) error {
	fs := newFlags("control rebuild-dump")
	basePath := fs.String("base", "", "the base dump (the kairo.dump of the snapshot kairo.dump.base names)")
	delta := fs.String("delta", "", "the directory with the snapshot's kairo.dump.recipe and kairo.dump.new")
	out := fs.String("out", "kairo.dump", "the dump to write")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 || *basePath == "" || *delta == "" {
		return usageError("control rebuild-dump --base FILE --delta DIR [--out FILE]")
	}
	rf, err := os.Open(filepath.Join(*delta, "kairo.dump.recipe"))
	if err != nil {
		return err
	}
	rec, err := dumpdelta.ReadRecipe(rf)
	rf.Close()
	if err != nil {
		return err
	}
	base, err := os.Open(*basePath)
	if err != nil {
		return err
	}
	defer base.Close()
	bi, err := base.Stat()
	if err != nil {
		return err
	}
	fresh, err := os.Open(filepath.Join(*delta, "kairo.dump.new"))
	if err != nil {
		return err
	}
	defer fresh.Close()
	f, err := os.Create(*out + ".partial")
	if err != nil {
		return err
	}
	err = dumpdelta.Rebuild(rec, base, bi.Size(), fresh, f)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(*out + ".partial")
		return err
	}
	if err = os.Rename(*out+".partial", *out); err != nil {
		return err
	}
	fmt.Printf("%s (%d bytes, sha256 %s)\n", *out, rec.Bytes, rec.SHA256)
	return nil
}
