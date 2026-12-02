package executor

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
)

func (p *PackServer) serveService(w http.ResponseWriter, r *http.Request, rest string) {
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
	if err := p.Store.AuthorizeService(r.Context(), p.NodeID, attemptID, hostPort, token); err != nil {
		p.warn(attemptID, "service request refused", "remote", r.RemoteAddr, "port", hostPort, "error", err)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	target := &url.URL{Scheme: "http", Host: "127.0.0.1:" + strconv.Itoa(hostPort)}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path = "/" + path
			pr.Out.URL.RawPath = ""
			pr.Out.Header.Del("Authorization")
		},
		FlushInterval: -1,
	}
	proxy.ServeHTTP(w, r)
}
