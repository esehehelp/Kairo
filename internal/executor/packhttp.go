package executor

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"kairo/internal/tlsutil"
)

func PackHTTPClient(tlsConfig *tls.Config) *http.Client {
	clientTLS := tlsConfig.Clone()
	clientTLS.NextProtos = []string{"http/1.1"}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 30 * time.Second, ResponseHeaderTimeout: time.Minute, IdleConnTimeout: 90 * time.Second}}
}

func PackHTTPServer(addr string, cert tls.Certificate, handler http.Handler) *http.Server {
	serverTLS := tlsutil.ServerConfig()
	serverTLS.Certificates = []tls.Certificate{cert}
	serverTLS.NextProtos = []string{"http/1.1"}
	return &http.Server{Addr: addr, TLSConfig: serverTLS, ReadHeaderTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute, Handler: handler,
		TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){}, ErrorLog: tlsutil.ServerErrorLog()}
}
