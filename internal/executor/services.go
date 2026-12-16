package executor

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"

	"kairo/internal/agentops"
)

const ServiceAuthorizationHeader = "Kairo-Service-Authorization"

var serviceProxyTransport = func() http.RoundTripper {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	return t
}()

func SetEscapedPath(u *url.URL, escaped string) error {
	path, err := url.PathUnescape(escaped)
	if err != nil {
		return err
	}
	u.Path, u.RawPath = path, escaped
	return nil
}

func (p *PackServer) serveService(w http.ResponseWriter, r *http.Request, rest string) {
	if escaped, ok := strings.CutPrefix(r.URL.EscapedPath(), agentops.ServicePathPrefix); ok {
		rest = escaped
	}
	attemptID, after, ok := strings.Cut(rest, "/")
	if !ok {
		after = ""
	}
	portText, path, _ := strings.Cut(after, "/")
	hostPort, err := strconv.Atoi(portText)
	token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !bearer || token == "" || attemptID == "" || err != nil || hostPort < 1 || hostPort > 65535 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	to, err := p.Store.AuthorizeService(r.Context(), p.NodeID, attemptID, hostPort, token)
	if err != nil {
		p.warn(attemptID, "service request refused", "remote", r.RemoteAddr, "port", hostPort, "error", err)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if to == "" {
		to = "127.0.0.1:" + strconv.Itoa(hostPort)
	}
	target := &url.URL{Scheme: "http", Host: to}
	out := &url.URL{}
	if err := SetEscapedPath(out, "/"+path); err != nil {
		http.Error(w, "bad path", http.StatusBadRequest)
		return
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path, pr.Out.URL.RawPath = out.Path, out.RawPath
			pr.Out.Header.Del("Authorization")
			if v := pr.In.Header.Get(ServiceAuthorizationHeader); v != "" {
				pr.Out.Header.Set("Authorization", v)
			}
			pr.Out.Header.Del(ServiceAuthorizationHeader)
		},
		Transport:     serviceProxyTransport,
		FlushInterval: -1,
	}
	proxy.ServeHTTP(w, r)
}
