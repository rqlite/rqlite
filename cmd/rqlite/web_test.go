package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/rqlite/rqlite/v10/cmd/rqlite/browser"
	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

func Test_consoleURL(t *testing.T) {
	for _, tt := range []struct {
		name   string
		scheme string
		addr   string
		prefix string
		want   string
	}{
		{
			name:   "http",
			scheme: "http",
			addr:   "127.0.0.1:4001",
			prefix: "/",
			want:   "http://127.0.0.1:4001/console/",
		},
		{
			name:   "https",
			scheme: "https",
			addr:   "127.0.0.1:4001",
			prefix: "/",
			want:   "https://127.0.0.1:4001/console/",
		},
		{
			name:   "hostname",
			scheme: "https",
			addr:   "db.example.com:4001",
			prefix: "/",
			want:   "https://db.example.com:4001/console/",
		},
		{
			name:   "hostname without port",
			scheme: "https",
			addr:   "db.example.com",
			prefix: "/",
			want:   "https://db.example.com/console/",
		},
		{
			name:   "IPv4 wildcard",
			scheme: "http",
			addr:   "0.0.0.0:4001",
			prefix: "/",
			want:   "http://localhost:4001/console/",
		},
		{
			name:   "IPv4 wildcard over https",
			scheme: "https",
			addr:   "0.0.0.0:4001",
			prefix: "/",
			want:   "https://localhost:4001/console/",
		},
		{
			name:   "IPv4 wildcard without port",
			scheme: "http",
			addr:   "0.0.0.0",
			prefix: "/",
			want:   "http://localhost/console/",
		},
		{
			name:   "IPv6 wildcard",
			scheme: "http",
			addr:   "[::]:4001",
			prefix: "/",
			want:   "http://localhost:4001/console/",
		},
		{
			name:   "IPv6 loopback",
			scheme: "http",
			addr:   "[::1]:4001",
			prefix: "/",
			want:   "http://[::1]:4001/console/",
		},
		{
			name:   "IPv6 address",
			scheme: "https",
			addr:   "[2001:db8::1]:4001",
			prefix: "/",
			want:   "https://[2001:db8::1]:4001/console/",
		},
		{
			name:   "URL prefix",
			scheme: "http",
			addr:   "127.0.0.1:4001",
			prefix: "/rqlite/",
			want:   "http://127.0.0.1:4001/rqlite/console/",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := consoleURL(tt.scheme, tt.addr, tt.prefix)
			if got != tt.want {
				t.Fatalf("unexpected URL, got %q, want %q", got, tt.want)
			}
		})
	}
}

// fakeStarter stands in for the function which starts the program that opens
// a browser. It records the programs it is asked to start, and starts none.
type fakeStarter struct {
	calls [][]string
}

func (f *fakeStarter) start(name string, args ...string) error {
	f.calls = append(f.calls, append([]string{name}, args...))
	return nil
}

// newFakeBrowser returns a Browser which behaves as it does on macOS, where
// a URL is opened by running "open URL", but which starts programs using the
// given fakeStarter.
func newFakeBrowser(f *fakeStarter) *browser.Browser {
	return &browser.Browser{
		GOOS:   "darwin",
		Getenv: func(string) string { return "" },
		Start:  f.start,
	}
}

// Test_web tests that the .web command checks the node serves a web console,
// tells the user the URL, and then opens that URL in a browser.
func Test_web(t *testing.T) {
	var gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := httpcl.NewClient(server.Client(), []string{strings.TrimPrefix(server.URL, "http://")})

	var out bytes.Buffer
	starter := &fakeStarter{}
	if err := web(&out, client, newFakeBrowser(starter)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	wantURL := server.URL + "/console/"
	if gotPath != "/console/" {
		t.Fatalf("unexpected path requested from node, got %q, want %q", gotPath, "/console/")
	}
	if got, want := out.String(), "Opening "+wantURL+" in your browser\n"; got != want {
		t.Fatalf("unexpected output, got %q, want %q", got, want)
	}
	if want := [][]string{{"open", wantURL}}; !reflect.DeepEqual(starter.calls, want) {
		t.Fatalf("unexpected programs started, got %q, want %q", starter.calls, want)
	}
}

// Test_web_NotFound tests that the .web command opens nothing when the node
// has no web console, as is the case with older versions of rqlite.
func Test_web_NotFound(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client := httpcl.NewClient(server.Client(), []string{strings.TrimPrefix(server.URL, "http://")})

	var out bytes.Buffer
	starter := &fakeStarter{}
	if err := web(&out, client, newFakeBrowser(starter)); err == nil {
		t.Fatal("expected an error when the node has no web console")
	}

	if out.Len() != 0 {
		t.Fatalf("expected no output, got %q", out.String())
	}
	if len(starter.calls) != 0 {
		t.Fatalf("expected no program to be started, got %q", starter.calls)
	}
}

// Test_web_TLS tests that the .web command opens an https URL when the shell
// is connected to the node over TLS.
func Test_web_TLS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := httpcl.NewClient(server.Client(), []string{strings.TrimPrefix(server.URL, "https://")},
		httpcl.WithScheme("https"))

	var out bytes.Buffer
	starter := &fakeStarter{}
	if err := web(&out, client, newFakeBrowser(starter)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.HasPrefix(server.URL, "https://") {
		t.Fatalf("test server is not using TLS: %s", server.URL)
	}
	if want := [][]string{{"open", server.URL + "/console/"}}; !reflect.DeepEqual(starter.calls, want) {
		t.Fatalf("unexpected programs started, got %q, want %q", starter.calls, want)
	}
}

// Test_web_BasicAuth tests that the .web command uses the shell's credentials
// to check the node serves a web console, but does not put those credentials
// in the URL it opens.
func Test_web_BasicAuth(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "bob" || password != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := httpcl.NewClient(server.Client(), []string{strings.TrimPrefix(server.URL, "http://")},
		httpcl.WithBasicAuth("bob", "secret"))

	var out bytes.Buffer
	starter := &fakeStarter{}
	if err := web(&out, client, newFakeBrowser(starter)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	wantURL := server.URL + "/console/"
	if got, want := out.String(), "Opening "+wantURL+" in your browser\n"; got != want {
		t.Fatalf("unexpected output, got %q, want %q", got, want)
	}
	if want := [][]string{{"open", wantURL}}; !reflect.DeepEqual(starter.calls, want) {
		t.Fatalf("unexpected programs started, got %q, want %q", starter.calls, want)
	}
}

const testConsoleURL = "http://localhost:4001/console/"

// Test_console_Open_SuccessStatus tests that the browser is opened when the
// node responds to a request for its console URL with a 2xx status.
func Test_console_Open_SuccessStatus(t *testing.T) {
	for _, status := range []int{
		http.StatusOK,
		http.StatusNoContent,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var out bytes.Buffer
			var opened []string
			c := &console{
				get: func(string) (*http.Response, error) {
					return &http.Response{StatusCode: status, Body: http.NoBody}, nil
				},
				open: func(u string) error {
					opened = append(opened, u)
					return nil
				},
				out: &out,
			}

			if err := c.Open(testConsoleURL); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if want := []string{testConsoleURL}; !reflect.DeepEqual(opened, want) {
				t.Fatalf("unexpected URLs opened, got %q, want %q", opened, want)
			}
		})
	}
}

// Test_console_Open_FailureStatus tests that nothing is opened when the node
// responds to a request for its console URL with a status which is not 2xx.
func Test_console_Open_FailureStatus(t *testing.T) {
	for _, status := range []int{
		http.StatusFound,
		http.StatusUnauthorized,
		http.StatusNotFound,
		http.StatusInternalServerError,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var out bytes.Buffer
			var opened []string
			c := &console{
				get: func(string) (*http.Response, error) {
					return &http.Response{StatusCode: status, Body: http.NoBody}, nil
				},
				open: func(u string) error {
					opened = append(opened, u)
					return nil
				},
				out: &out,
			}

			if err := c.Open(testConsoleURL); err == nil {
				t.Fatal("expected an error")
			}
			if len(opened) != 0 {
				t.Fatalf("expected no URL to be opened, got %q", opened)
			}
			if out.Len() != 0 {
				t.Fatalf("expected no output, got %q", out.String())
			}
		})
	}
}

// Test_console_Open_Unreachable tests that nothing is opened when the node
// cannot be reached.
func Test_console_Open_Unreachable(t *testing.T) {
	errGet := errors.New("connection refused")
	var out bytes.Buffer
	var opened []string
	c := &console{
		get: func(string) (*http.Response, error) {
			return nil, errGet
		},
		open: func(u string) error {
			opened = append(opened, u)
			return nil
		},
		out: &out,
	}

	if err := c.Open(testConsoleURL); !errors.Is(err, errGet) {
		t.Fatalf("unexpected error, got %v, want %v", err, errGet)
	}
	if len(opened) != 0 {
		t.Fatalf("expected no URL to be opened, got %q", opened)
	}
	if out.Len() != 0 {
		t.Fatalf("expected no output, got %q", out.String())
	}
}

// Test_console_Open_BrowserFails tests that when the browser cannot be opened
// the user is told the URL and the reason, and no error is returned.
func Test_console_Open_BrowserFails(t *testing.T) {
	var out bytes.Buffer
	c := &console{
		get: func(string) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		},
		open: func(string) error {
			return errors.New("failed to start xdg-open: executable file not found")
		},
		out: &out,
	}

	if err := c.Open(testConsoleURL); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := "Opening http://localhost:4001/console/ in your browser\n" +
		"Could not open a browser: failed to start xdg-open: executable file not found\n"
	if got := out.String(); got != want {
		t.Fatalf("unexpected output, got %q, want %q", got, want)
	}
}
