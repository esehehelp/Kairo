package api

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/executor"
	"kairo/internal/store"
)

const (
	servicesRoute            = "/api/services/"
	KairoAuthorizationHeader = "Kairo-Authorization"
)

func serviceCredential(r *http.Request) (string, bool) {
	if !strings.HasPrefix(r.URL.Path, servicesRoute) {
		return "", false
	}
	v := r.Header.Get(KairoAuthorizationHeader)
	return v, v != ""
}

func kairoCredential(header string) bool {
	token, ok := strings.CutPrefix(header, "Bearer ")
	if !ok {
		return false
	}
	for _, prefix := range []string{"kairo_" + store.RoleAdmin + "_", "kairo_" + store.RoleRead + "_", "kairo_" + store.RoleNode + "_", attemptTokenPrefix} {
		if strings.HasPrefix(token, prefix) {
			return true
		}
	}
	return false
}

type serviceLoads struct {
	mu       sync.Mutex
	inflight map[string]int
	next     int
}

func (l *serviceLoads) pick(endpoints []store.ServiceEndpoint) (store.ServiceEndpoint, func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inflight == nil {
		l.inflight = map[string]int{}
	}
	start := l.next % len(endpoints)
	l.next++
	chosen := endpoints[start]
	for i := 1; i < len(endpoints); i++ {
		e := endpoints[(start+i)%len(endpoints)]
		if l.inflight[e.AttemptID] < l.inflight[chosen.AttemptID] {
			chosen = e
		}
	}
	l.inflight[chosen.AttemptID]++
	return chosen, func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.inflight[chosen.AttemptID]--; l.inflight[chosen.AttemptID] <= 0 {
			delete(l.inflight, chosen.AttemptID)
		}
	}
}

func serviceRetryAfter(reason string) time.Duration {
	if reason == store.ServiceStarting {
		return 5 * time.Second
	}
	return 30 * time.Second
}

func (s *Server) serviceTransport() (http.RoundTripper, error) {
	s.serviceOnce.Do(func() {
		if s.ServiceTransport != nil {
			s.serviceRT = s.ServiceTransport
			return
		}
		pool := x509.NewCertPool()
		if len(s.ServiceCA) == 0 || !pool.AppendCertsFromPEM(s.ServiceCA) {
			s.serviceErr = errors.New("the daemon has no CA to reach the agents' transfer endpoints with (its TLS CA)")
			return
		}
		s.serviceRT = &http.Transport{
			TLSClientConfig:       &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}},
			ForceAttemptHTTP2:     false,
			MaxIdleConnsPerHost:   8,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 0,
		}
	})
	return s.serviceRT, s.serviceErr
}

func escapedServicePath(r *http.Request) string {
	rest, ok := strings.CutPrefix(r.URL.EscapedPath(), servicesRoute)
	if parts := strings.SplitN(rest, "/", 4); ok && len(parts) == 4 {
		return parts[3]
	}
	return url.PathEscape(r.PathValue("path"))
}

func (s *Server) listServices(w http.ResponseWriter, r *http.Request) {
	var services []store.RunningService
	var err error
	if p := principalOf(r); p.Worker != nil {
		services, err = s.Store.RunningServicesFor(r.Context(), p.Worker.AttemptID)
	} else {
		services, err = s.Store.RunningServices(r.Context())
	}
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"services": services})
}

func (s *Server) serviceProxy(w http.ResponseWriter, r *http.Request) {
	project, name := r.PathValue("project"), r.PathValue("name")
	port, err := strconv.Atoi(r.PathValue("port"))
	if err != nil || port < 1 || port > 65535 {
		writeError(w, fmt.Errorf("%q is no port", r.PathValue("port")))
		return
	}
	transport, err := s.serviceTransport()
	if err != nil {
		writeError(w, err)
		return
	}
	endpoints, err := s.Store.ServiceEndpoints(r.Context(), project, name, port)
	if wait, ok := errors.AsType[*store.ServiceWait](err); ok {
		w.Header().Set("Retry-After", strconv.Itoa(int(serviceRetryAfter(wait.Reason).Seconds())))
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"code": "service_unavailable", "error": wait.Error(), "reason": wait.Reason, "task": wait.Task, "since": wait.Since})
		return
	}
	if err != nil {
		writeError(w, err)
		return
	}
	endpoint, done := s.serviceLoads.pick(endpoints)
	defer done()
	token, err := s.Store.GrantService(r.Context(), endpoint)
	if err != nil {
		writeError(w, err)
		return
	}
	serviceAuth := r.Header.Get(executor.ServiceAuthorizationHeader)
	if _, ok := serviceCredential(r); ok && serviceAuth == "" && !kairoCredential(r.Header.Get("Authorization")) {
		serviceAuth = r.Header.Get("Authorization")
	}
	target := &url.URL{Scheme: "https", Host: endpoint.PackAddr}
	out := &url.URL{}
	if err := executor.SetEscapedPath(out, agentops.ServicePathPrefix+url.PathEscape(endpoint.AttemptID)+"/"+strconv.Itoa(endpoint.HostPort)+"/"+escapedServicePath(r)); err != nil {
		writeError(w, fmt.Errorf("the path %q: %w", r.URL.EscapedPath(), err))
		return
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path, pr.Out.URL.RawPath = out.Path, out.RawPath
			pr.Out.Header.Del(KairoAuthorizationHeader)
			pr.Out.Header.Del(executor.ServiceAuthorizationHeader)
			for name := range pr.Out.Header {
				if strings.HasPrefix(name, "X-Kairo-") {
					pr.Out.Header.Del(name)
				}
			}
			if serviceAuth != "" {
				pr.Out.Header.Set(executor.ServiceAuthorizationHeader, serviceAuth)
			}
			pr.Out.Header.Set("Authorization", "Bearer "+token)
		},
		Transport:     transport,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			fmt.Fprintf(w, "{\"code\":\"bad_gateway\",\"error\":%q}\n", fmt.Sprintf("%s/%s port %d on node %s: %v", project, endpoint.Task, port, endpoint.NodeID, err))
		},
	}
	proxy.ServeHTTP(w, r)
}
