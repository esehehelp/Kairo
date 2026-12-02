package main

import (
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"

	"kairo/internal/executor"
)

func TestTheForwardCarriesTheClientsAuthorizationApart(t *testing.T) {
	base, _ := url.Parse("https://192.0.2.1:7474/api/services/p/t/8200/")
	in := httptest.NewRequest("POST", "http://127.0.0.1:8201/v1/chat/completions", nil)
	in.Header.Set("Authorization", "Bearer client-key")
	out := in.Clone(in.Context())
	forwardRewrite(base, "kairo-token")(&httputil.ProxyRequest{In: in, Out: out})
	if out.URL.String() != "https://192.0.2.1:7474/api/services/p/t/8200/v1/chat/completions" || out.Header.Get("Authorization") != "Bearer kairo-token" ||
		out.Header.Get(executor.ServiceAuthorizationHeader) != "Bearer client-key" {
		t.Fatalf("%s %v", out.URL, out.Header)
	}
	bare := httptest.NewRequest("GET", "http://127.0.0.1:8200/health", nil)
	out = bare.Clone(bare.Context())
	forwardRewrite(base, "kairo-token")(&httputil.ProxyRequest{In: bare, Out: out})
	if _, ok := out.Header[executor.ServiceAuthorizationHeader]; ok {
		t.Fatalf("%v", out.Header)
	}
}
