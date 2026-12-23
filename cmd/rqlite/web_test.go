package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rqlite/rqlite/v10/cmd/rqlite/browser"
	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

func Test_ConsoleURL(t *testing.T) {
	for _, tt := range []struct {
		host, prefix, want string
	}{
		{"db.example.com", "/", "http://db.example.com/console/"},
		{"127.0.0.1:4001", "/db", "http://127.0.0.1:4001/db/console/"},
		{"[::1]:4001", "/my%20db/", "http://[::1]:4001/my%20db/console/"},
		{"0.0.0.0:4001", "/", "http://localhost:4001/console/"},
		{"[::]:4001", "/", "http://localhost:4001/console/"},
		{"0.0.0.0", "/", "http://localhost/console/"},
	} {
		client := httpcl.NewClient(http.DefaultClient, []string{tt.host}, httpcl.WithPrefix(tt.prefix))
		got, err := consoleURL(client)
		if err != nil || got != tt.want {
			t.Errorf("consoleURL(%q, %q) = %q, %v, want %q", tt.host, tt.prefix, got, err, tt.want)
		}
	}
}

func Test_WebAfterFailover(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /db/status", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("GET /db/console/{$}", func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); !ok || user != "bob" || pass != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	node := httptest.NewTLSServer(mux)
	defer node.Close()
	offline := httptest.NewTLSServer(http.NotFoundHandler())
	offline.Close()

	hosts := []string{offline.Listener.Addr().String(), node.Listener.Addr().String()}
	client := httpcl.NewClient(node.Client(), hosts, httpcl.WithScheme("https"),
		httpcl.WithPrefix("/db/"), httpcl.WithBasicAuth("bob", "secret"))
	resp, err := client.Get("/db/status")
	var changed *httpcl.HostChangedError
	if !errors.As(err, &changed) {
		t.Fatalf("expected failover, got %v", err)
	}
	resp.Body.Close()

	var out strings.Builder
	var opened string
	err = web(&out, client, func(u string) error {
		opened = u
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := node.URL + "/db/console/"
	if opened != want {
		t.Fatalf("opened %q, want %q", opened, want)
	}
	if wantMsg := "Opening the rqlite web console at " + want + "\n"; out.String() != wantMsg {
		t.Fatalf("got %q, want %q", out.String(), wantMsg)
	}
}

func Test_WebUnavailable(t *testing.T) {
	for _, tt := range []struct {
		status int
		errExp string
	}{
		{http.StatusFound, "302"},
		{http.StatusUnauthorized, "unauthorized"},
		{http.StatusNotFound, "no web console"},
		{http.StatusInternalServerError, "500"},
		{0, "failed to reach web console"},
	} {
		node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tt.status)
		}))
		client := httpcl.NewClient(node.Client(), []string{node.Listener.Addr().String()})
		if tt.status == 0 {
			node.Close()
		}
		err := web(io.Discard, client, func(u string) error {
			t.Errorf("unexpected browser launch for %q", u)
			return nil
		})
		node.Close()
		if err == nil || !strings.Contains(err.Error(), tt.errExp) {
			t.Errorf("status %d: got error %v, want %q", tt.status, err, tt.errExp)
		}
	}
}

func Test_WebNoDisplay(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer node.Close()
	client := httpcl.NewClient(node.Client(), []string{node.Listener.Addr().String()})
	var out strings.Builder
	if err := web(&out, client, func(string) error { return browser.ErrNoDisplay }); err != nil {
		t.Fatal(err)
	}
	want := "Opening the rqlite web console at " + node.URL + "/console/\n" +
		"Could not open a browser: " + browser.ErrNoDisplay.Error() + "\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}
