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
	"time"

	"kairo/internal/agentops"
)

const servicesRoute = "/api/services/"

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
			ResponseHeaderTimeout: 0,
		}
	})
	return s.serviceRT, s.serviceErr
}

func (s *Server) listServices(w http.ResponseWriter, r *http.Request) {
	services, err := s.Store.RunningServices(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"services": services})
}

func (s *Server) serviceProxy(w http.ResponseWriter, r *http.Request) {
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
	endpoint, err := s.Store.ServiceEndpoint(r.Context(), r.PathValue("project"), r.PathValue("task"), port)
	if err != nil {
		writeError(w, err)
		return
	}
	token, err := s.Store.GrantService(r.Context(), endpoint)
	if err != nil {
		writeError(w, err)
		return
	}
	target := &url.URL{Scheme: "https", Host: endpoint.PackAddr}
	path := agentops.ServicePathPrefix + endpoint.AttemptID + "/" + strconv.Itoa(endpoint.HostPort) + "/" + r.PathValue("path")
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path = path
			pr.Out.URL.RawPath = ""
			pr.Out.Header.Set("Authorization", "Bearer "+token)
		},
		Transport:     transport,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			fmt.Fprintf(w, "{\"code\":\"bad_gateway\",\"error\":%q}\n", fmt.Sprintf("%s/%s port %d on node %s: %v", r.PathValue("project"), r.PathValue("task"), port, endpoint.NodeID, err))
		},
	}
	proxy.ServeHTTP(w, r)
}
