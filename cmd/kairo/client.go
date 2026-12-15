package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kairo/internal/buildinfo"
	"kairo/internal/tlsutil"
)

const defaultAPIURL = "https://127.0.0.1:7474"

var errNoToken = errors.New("no Kairo token: set KAIRO_TOKEN, KAIRO_TOKEN_FILE or run `kairo token create ... --save`")

func apiFlag(fs *flag.FlagSet) *string {
	return fs.String("api", "", "Kairo API URL (default: $KAIRO_API, else "+defaultAPIURL+"; token and CA: see kairo help)")
}

type apiClient struct {
	baseURL string
	token   string
	http    *http.Client
	ctx     context.Context
}

func kairoConfigDir() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "kairo"), nil
}

type apiSettings struct {
	url    string
	token  string
	caPath string
	caPEM  []byte
}

func resolveSettings(apiFlag string) (apiSettings, error) {
	base := apiFlag
	if base == "" {
		base = os.Getenv("KAIRO_API")
	}
	if base == "" {
		base = defaultAPIURL
	}
	base = strings.TrimRight(base, "/")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return apiSettings{}, fmt.Errorf("invalid Kairo API URL %q: want https://HOST:PORT", base)
	}
	if parsed.User != nil {
		return apiSettings{}, fmt.Errorf("invalid Kairo API URL: credentials do not belong in the URL (use KAIRO_TOKEN)")
	}
	token, err := resolveToken()
	if err != nil {
		return apiSettings{}, err
	}
	if token != "" && !tokenTransportAllowed(parsed) {
		return apiSettings{}, fmt.Errorf("refusing to send a token over plain http to %s: use https", parsed.Host)
	}
	caPath, caPEM, err := resolveCA()
	if err != nil {
		return apiSettings{}, err
	}
	return apiSettings{url: base, token: token, caPath: caPath, caPEM: caPEM}, nil
}

func newAPIClient(apiFlag string) (*apiClient, error) {
	settings, err := resolveSettings(apiFlag)
	if err != nil {
		return nil, err
	}
	tlsConfig, err := tlsutil.ClientConfig(settings.caPEM)
	if err != nil {
		return nil, fmt.Errorf("Kairo CA: %w", err)
	}
	return &apiClient{
		baseURL: settings.url,
		token:   settings.token,
		http: &http.Client{
			Timeout:   30 * time.Second,
			Transport: &http.Transport{Proxy: nil, TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func setKairoHeaders(h http.Header, token string) {
	if token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	if caller := callerValue(); caller != "" {
		h.Set(callerHeader, caller)
	}
	for header, env := range map[string]string{"X-Kairo-Reason": "KAIRO_REASON", "X-Kairo-Session": "KAIRO_SESSION"} {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			h.Set(header, v)
		}
	}
}

func resolveToken() (string, error) {
	if token := strings.TrimSpace(os.Getenv("KAIRO_TOKEN")); token != "" {
		return token, nil
	}
	if path := os.Getenv("KAIRO_TOKEN_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("KAIRO_TOKEN_FILE: %w", err)
		}
		token := strings.TrimSpace(string(data))
		if token == "" {
			return "", fmt.Errorf("KAIRO_TOKEN_FILE %s is empty", path)
		}
		return token, nil
	}
	dir, err := kairoConfigDir()
	if err != nil {
		return "", nil
	}
	data, err := os.ReadFile(filepath.Join(dir, "token"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read token: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}

func resolveCA() (string, []byte, error) {
	if path := os.Getenv("KAIRO_CA_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", nil, fmt.Errorf("KAIRO_CA_FILE: %w", err)
		}
		return path, data, nil
	}
	dir, err := kairoConfigDir()
	if err != nil {
		return "", nil, nil
	}
	path := filepath.Join(dir, tlsutil.CACertFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("read CA: %w", err)
	}
	return path, data, nil
}

func tokenTransportAllowed(u *url.URL) bool {
	if u.Host == "" || u.User != nil {
		return false
	}
	switch u.Scheme {
	case "https":
		return true
	case "http":
		return isLoopback(u.Hostname())
	default:
		return false
	}
}

func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c *apiClient) do(method, path string, body any) (int, []byte, error) {
	status, _, payload, err := c.send(method, path, body)
	return status, payload, err
}

func (c *apiClient) send(method, path string, body any) (int, http.Header, []byte, error) {
	if c.token == "" && path != "/health" {
		return 0, nil, nil, errNoToken
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	ctx := c.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	setKairoHeaders(req.Header, c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, payload, nil
}

func (c *apiClient) callJSON(method, path string, body, target any) error {
	payload, err := c.call(method, path, body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(payload, target); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func (c *apiClient) call(method, path string, body any) ([]byte, error) {
	status, payload, err := c.do(method, path, body)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, httpError(status, payload)
	}
	return payload, nil
}

func (c *apiClient) print(method, path string, body any) error {
	payload, err := c.call(method, path, body)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(payload)
	return err
}

type apiError struct {
	Status        int
	Code, Message string
	RouteMissing  bool
	text          string
}

func (e *apiError) Error() string { return e.text }

func notFound(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && ae.Status == http.StatusNotFound && !ae.RouteMissing
}

func routeMissing(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && ae.RouteMissing
}

func olderDaemonHint() string {
	return "the daemon may be older than this CLI (cli " + buildinfo.Version() + "); restart it from the same build"
}

func httpError(status int, payload []byte) error {
	var wire struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if json.Unmarshal(payload, &wire) == nil && wire.Error != "" {
		code := wire.Code
		if code == "" {
			code = strings.ToLower(http.StatusText(status))
		}
		return &apiError{Status: status, Code: wire.Code, Message: wire.Error, text: fmt.Sprintf("HTTP %d %s: %s", status, code, wire.Error)}
	}
	text := strings.TrimSpace(string(payload))
	if len(text) > 200 {
		text = text[:200] + "..."
	}
	message := fmt.Sprintf("HTTP %d %s", status, http.StatusText(status))
	if status >= 300 && status < 400 {
		message += " (redirects are not followed)"
	}
	if text != "" {
		message += ": " + text
	}
	missing := status == http.StatusNotFound || status == http.StatusMethodNotAllowed
	if missing {
		message += "; " + olderDaemonHint()
	}
	return &apiError{Status: status, RouteMissing: missing, text: message}
}
