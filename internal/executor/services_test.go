package executor

import (
	"net/http"
	"net/url"
	"testing"
)

func TestTheAgentsServiceProxyGoesThroughNoHTTPProxy(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://192.0.2.1:3128")
	transport, ok := serviceProxyTransport.(*http.Transport)
	if !ok || transport.Proxy != nil {
		t.Fatalf("the service proxy's transport: %+v", serviceProxyTransport)
	}
	u := &url.URL{}
	if err := SetEscapedPath(u, "/files/a%2Fb/c%20d"); err != nil || u.Path != "/files/a/b/c d" || u.EscapedPath() != "/files/a%2Fb/c%20d" {
		t.Fatalf("path %q, escaped %q: %v", u.Path, u.EscapedPath(), err)
	}
	if err := SetEscapedPath(u, "/bad%zz"); err == nil {
		t.Fatal("a path that is not escaped right accepted")
	}
}
