package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"text/tabwriter"

	"kairo/internal/executor"
	"kairo/internal/store"
)

func serviceBase(client *apiClient, project, name, port string) (*url.URL, error) {
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return nil, usageError("%q is no port", port)
	}
	base, err := url.Parse(strings.TrimRight(client.baseURL, "/"))
	if err != nil {
		return nil, err
	}
	base.Path += "/api/services/" + url.PathEscape(project) + "/" + url.PathEscape(name) + "/" + port + "/"
	return base, nil
}

func serviceList(args []string) error {
	fs := newFlags("service list")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("service list takes no arguments")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodGet, "/api/services", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var out struct {
		Services []store.RunningService `json:"services"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return err
	}
	if len(out.Services) == 0 {
		fmt.Println("no attempt runs on the service segment")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "PROJECT\tTASK\tDNS\tNODE\tADDRESS\tPORTS")
	for _, s := range out.Services {
		ports := make([]string, len(s.Ports))
		for i, p := range s.Ports {
			ports[i] = strconv.Itoa(p)
		}
		if len(ports) == 0 {
			ports = []string{"-"}
		}
		dns := s.DNS
		if dns == "" {
			dns = "-"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", s.Project, s.Task, dns, s.NodeID, s.Address, strings.Join(ports, ","))
	}
	return w.Flush()
}

func serviceURL(args []string) error {
	fs := newFlags("service url")
	api := apiFlag(fs)
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 3 {
		return usageError("service url takes PROJECT NAME PORT (NAME: a task, or the dns its tasks declare)")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	base, err := serviceBase(client, positional[0], positional[1], positional[2])
	if err != nil {
		return err
	}
	fmt.Println(base.String())
	return nil
}

func serviceForward(args []string) error {
	fs := newFlags("service forward")
	api := apiFlag(fs)
	listen := fs.String("listen", "", "the local address to listen on (default 127.0.0.1:PORT)")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 3 {
		return usageError("service forward takes PROJECT NAME PORT (NAME: a task, or the dns its tasks declare)")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	base, err := serviceBase(client, positional[0], positional[1], positional[2])
	if err != nil {
		return err
	}
	address := *listen
	if address == "" {
		address = "127.0.0.1:" + positional[2]
	}
	transport := client.http.Transport
	proxy := &httputil.ReverseProxy{
		Rewrite:       forwardRewrite(base, client.token),
		Transport:     transport,
		FlushInterval: -1,
	}
	server := &http.Server{Addr: address, Handler: proxy}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	go func() {
		<-stop
		server.Close()
	}()
	fmt.Fprintf(os.Stderr, "forwarding http://%s to %s\n", address, base.String())
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func forwardRewrite(base *url.URL, token string) func(*httputil.ProxyRequest) {
	return func(pr *httputil.ProxyRequest) {
		pr.Out.URL.Scheme, pr.Out.URL.Host = base.Scheme, base.Host
		pr.Out.URL.Path = strings.TrimRight(base.Path, "/") + "/" + strings.TrimLeft(pr.In.URL.Path, "/")
		pr.Out.URL.RawPath = ""
		pr.Out.Host = base.Host
		if v := pr.In.Header.Get("Authorization"); v != "" {
			pr.Out.Header.Set(executor.ServiceAuthorizationHeader, v)
		}
		pr.Out.Header.Set("Authorization", "Bearer "+token)
	}
}
