package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"kairo/internal/config"
	"kairo/internal/secfile"
	"kairo/internal/store"
)

func tokenAction(action string, args []string) error {
	fs := newFlags("token " + action)
	configPath := fs.String("config", "", "daemon TOML configuration (its database is used)")
	databaseURL := fs.String("database-url", "", "the daemon's PostgreSQL database")
	var name, role, node, out, onBehalfOf *string
	var save, force, roleDefault *bool
	var scopes stringList
	scopeHelp := "what the token may change and reach (repeatable): cluster, projects:<project>|projects:*, services:<project>|services:* (a project covers its <project>-* family); without any, an admin token may do everything and a read token reaches no service; scopes bound changes and services, not what the token may read"
	if action == "create" || action == "scope" {
		fs.Var(&scopes, "scope", scopeHelp)
	}
	if action == "scope" {
		roleDefault = fs.Bool("default", false, "drop the token's scopes: it may again do what its role allows")
	}
	if action == "create" {
		name = fs.String("name", "", "token name (unique among active tokens)")
		role = fs.String("role", "", "admin, read or node")
		node = fs.String("node", "", "with --role node: the node the token is bound to")
		onBehalfOf = fs.String("for", "", "an AI agent's token: the person it acts for (each change it makes then needs a reason)")
		save = fs.Bool("save", false, "write the token to <user config dir>/kairo/token instead of printing it")
		out = fs.String("out", "", "write the token to FILE instead of printing it")
		force = fs.Bool("force", false, "with --save or --out: replace an existing file")
	}
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	switch action {
	case "revoke":
		if len(positional) != 1 {
			return errors.New("token revoke requires ID_OR_NAME")
		}
	case "scope":
		if len(positional) != 1 {
			return errors.New("token scope requires ID_OR_NAME")
		}
		if *roleDefault == (len(scopes) != 0) {
			return errors.New("token scope needs either --scope (repeatable) or --default")
		}
	default:
		if len(positional) != 0 {
			return fmt.Errorf("token %s takes no positional arguments", action)
		}
	}
	var target string
	if action == "create" {
		if *save && *out != "" {
			return errors.New("--save and --out are exclusive")
		}
		if *force && !*save && *out == "" {
			return errors.New("--force applies only with --save or --out")
		}
		if *role == store.RoleNode && *node == "" {
			return errors.New("a node token needs --node NODE_ID")
		}
		target = *out
		if *save {
			dir, err := kairoConfigDir()
			if err != nil {
				return err
			}
			target = filepath.Join(dir, "token")
		}
		if target != "" && !*force {
			if _, err := os.Stat(target); err == nil {
				return fmt.Errorf("%s exists; pass --force to replace it", target)
			}
		}
	}
	st, err := openTokenStore(*configPath, *databaseURL)
	if err != nil {
		return err
	}
	defer st.Close()
	ctx := context.Background()
	switch action {
	case "create":
		var scoped *[]string
		if len(scopes) != 0 {
			list := []string(scopes)
			scoped = &list
		}
		return tokenCreate(ctx, st, *name, *role, *node, *onBehalfOf, scoped, target, *force)
	case "list":
		return tokenList(ctx, st)
	case "scope":
		var scoped *[]string
		if !*roleDefault {
			list := []string(scopes)
			scoped = &list
		}
		token, err := st.SetAPITokenScopes(ctx, positional[0], scoped)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s: %s\n", token.ID, token.Name, scopesText(token.Scopes))
		return nil
	default:
		if err := st.RevokeAPIToken(ctx, positional[0]); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return fmt.Errorf("no active token with id or name %q", positional[0])
			}
			return err
		}
		fmt.Println("revoked", positional[0])
		return nil
	}
}

func parseInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		if len(args) > len(rest) && args[len(args)-len(rest)-1] == "--" {
			return append(positional, rest...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

func openTokenStore(configPath, databaseURL string) (*store.Store, error) {
	if (configPath == "") == (databaseURL == "") {
		return nil, errors.New("need exactly one of --config or --database-url")
	}
	if configPath != "" {
		daemonConfig, err := config.Load(configPath)
		if err != nil {
			return nil, fmt.Errorf("load config: %w", err)
		}
		if databaseURL, err = daemonConfig.Database(); err != nil {
			return nil, err
		}
	}
	st, err := store.OpenExisting(databaseURL)
	if errors.Is(err, store.ErrNoSchema) {
		return nil, fmt.Errorf("no Kairo database at %s (run `kairo serve` once to create it): %w", config.RedactDatabase(databaseURL), err)
	}
	return st, err
}

func scopesText(scopes *[]string) string {
	if scopes == nil {
		return "what its role allows"
	}
	if len(*scopes) == 0 {
		return "nothing but reading"
	}
	return strings.Join(*scopes, " ")
}

func tokenCreate(ctx context.Context, st *store.Store, name, role, node, onBehalfOf string, scopes *[]string, target string, force bool) error {
	token, plaintext, err := st.CreateAPITokenScoped(ctx, name, role, node, onBehalfOf, scopes)
	if err != nil {
		return err
	}
	what := token.Role + " token"
	if token.OnBehalfOf != nil {
		what = fmt.Sprintf("%s agent token acting for %s (its changes need KAIRO_REASON)", token.Role, *token.OnBehalfOf)
	}
	note := fmt.Sprintf("kairo: %s %q (%s); the token is shown only now and cannot be recovered", what, token.Name, token.ID)
	if target == "" {
		fmt.Fprintln(os.Stderr, note)
		fmt.Println(plaintext)
		return nil
	}
	if err := writeSecretFile(target, plaintext+"\n", force); err != nil {
		if revokeErr := st.RevokeAPIToken(ctx, token.ID); revokeErr != nil {
			return fmt.Errorf("%w (and revoking token %s failed: %v)", err, token.ID, revokeErr)
		}
		return fmt.Errorf("%w (token %s revoked)", err, token.ID)
	}
	fmt.Fprintln(os.Stderr, strings.Replace(note, "shown only now", "written only to this file", 1))
	fmt.Println(target)
	return nil
}

func writeSecretFile(path, content string, force bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	flags := os.O_WRONLY | os.O_CREATE | os.O_EXCL
	if force {
		flags = os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if errors.Is(err, os.ErrExist) {
		return fmt.Errorf("%s exists; pass --force to replace it", path)
	}
	if err != nil {
		return err
	}
	if err := f.Chmod(0o600); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		f.Close()
		return err
	}
	if _, err := f.WriteString(content); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return secfile.Restrict(path)
}

func tokenList(ctx context.Context, st *store.Store) error {
	tokens, err := st.ListAPITokens(ctx)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tNAME\tROLE\tKIND\tFOR\tSCOPES\tNODE\tCREATED\tLAST USED\tREVOKED")
	orDash := func(value *string) string {
		if value == nil || *value == "" {
			return "-"
		}
		return *value
	}
	for _, t := range tokens {
		scoped := "-"
		if t.Scopes != nil {
			scoped = strings.Join(*t.Scopes, ",")
			if scoped == "" {
				scoped = "(none)"
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", t.ID, t.Name, t.Role, t.Kind, orDash(t.OnBehalfOf), scoped, orDash(t.NodeID), t.CreatedAt, orDash(t.LastUsedAt), orDash(t.RevokedAt))
	}
	return w.Flush()
}
