package http

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestClient_RedirectPreservesBody(t *testing.T) {
	const payload = `["INSERT INTO foo VALUES (1)"]`
	for _, tt := range []struct {
		name string
		body io.Reader
	}{
		{"string", strings.NewReader(payload)},
		{"bytes", bytes.NewReader([]byte(payload))},
		{"buffer", bytes.NewBufferString(payload)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var serverURL string
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				if r.Method != http.MethodPost || string(body) != payload {
					t.Errorf("%s received %s %q, want POST %q", r.URL.Path, r.Method, body, payload)
				}
				if r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("Content-Type was lost at %s", r.URL.Path)
				}
				if user, pass, ok := r.BasicAuth(); !ok || user != "user" || pass != "password" {
					t.Errorf("authentication was lost at %s", r.URL.Path)
				}
				switch r.URL.Path {
				case "/first":
					http.Redirect(w, r, serverURL+"/second", http.StatusMovedPermanently)
				case "/second":
					http.Redirect(w, r, serverURL+"/last", http.StatusMovedPermanently)
				}
			}))
			defer server.Close()
			serverURL = server.URL
			u, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			httpClient := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}}
			client := NewClient(httpClient, []string{u.Host}, WithBasicAuth("user", "password"))
			resp, err := client.PostWithHeaders("/first", tt.body, http.Header{"Content-Type": {"application/json"}})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK || calls != 3 {
				t.Fatalf("got status %d after %d requests, want 200 after 3", resp.StatusCode, calls)
			}
		})
	}
}

func TestClient_QueryWhenAllAvailable(t *testing.T) {
	node1 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer node1.Close()

	node2 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer node2.Close()

	httpClient := http.DefaultClient

	u1, _ := url.Parse(node1.URL)
	u2, _ := url.Parse(node2.URL)
	client := NewClient(httpClient, []string{u1.Host, u2.Host})
	res, err := client.Query(&url.URL{
		Path: "/",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	defer res.Body.Close()

	if client.currentHost != 0 {
		t.Errorf("expected to only forward requests to the first host")
	}

	if got, want := client.Host(), u1.Host; got != want {
		t.Errorf("unexpected host, got %q, want %q", got, want)
	}

	if got, want := client.Scheme(), "http"; got != want {
		t.Errorf("unexpected scheme, got %q, want %q", got, want)
	}

	if res.StatusCode != http.StatusOK {
		t.Errorf("unexpected status code, expected '200' got '%d'", res.StatusCode)
	}
}

func TestClient_QueryWhenSomeAreAvailable(t *testing.T) {
	node1 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))

	node2 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer node2.Close()

	httpClient := http.DefaultClient

	// Shutting down one of the hosts making it unavailable
	node1.Close()

	u1, _ := url.Parse(node1.URL)
	u2, _ := url.Parse(node2.URL)
	client := NewClient(httpClient, []string{u1.Host, u2.Host})
	res, err := client.Query(&url.URL{
		Path: "/",
	})
	// If the request succeeds after changing hosts, it should be reflected in the returned error
	// as HostChangedError
	if err == nil {
		defer res.Body.Close() // No error, might have a body to close
		t.Errorf("expected HostChangedError got nil instead")
	}

	hcerr, ok := err.(*HostChangedError)

	if !ok {
		t.Errorf("unexpected error occurred: %v", err)
	}

	if hcerr.NewHost != u2.Host {
		t.Errorf("unexpected responding host")
	}

	if client.currentHost != 1 {
		t.Errorf("expected to move on to the following host")
	}

	if got, want := client.Host(), u2.Host; got != want {
		t.Errorf("unexpected host after failover, got %q, want %q", got, want)
	}

	if res.StatusCode != http.StatusOK {
		t.Errorf("unexpected status code, expected '200' got '%d'", res.StatusCode)
	}
}

func TestClient_QueryWhenAllUnavailable(t *testing.T) {
	node1 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))

	node2 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))

	httpClient := http.DefaultClient

	u1, _ := url.Parse(node1.URL)
	u2, _ := url.Parse(node2.URL)

	// Shutting down both nodes, both of them now are unavailable
	node1.Close()
	node2.Close()
	client := NewClient(httpClient, []string{u1.Host, u2.Host})
	_, err := client.Query(&url.URL{
		Path: "/",
	})

	if err != ErrNoAvailableHost {
		t.Errorf("Expected %v, got: %v", ErrNoAvailableHost, err)
	}
}

func TestClient_BasicAuthIsForwarded(t *testing.T) {
	mockAuth := func(request *http.Request) bool {
		user, pass, ok := request.BasicAuth()
		if ok {
			if user == "john" && pass == "p:a:ss" {
				return true
			}
		}
		return false
	}
	node1 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if mockAuth(request) {
			writer.WriteHeader(http.StatusOK)
			return
		}
		writer.WriteHeader(http.StatusUnauthorized)
	}))
	defer node1.Close()

	node2 := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if mockAuth(request) {
			writer.WriteHeader(http.StatusOK)
			return
		}
		writer.WriteHeader(http.StatusUnauthorized)
	}))
	defer node2.Close()

	httpClient := http.DefaultClient

	u1, _ := url.Parse(node1.URL)
	u2, _ := url.Parse(node2.URL)
	client := NewClient(httpClient, []string{u1.Host, u2.Host}, WithBasicAuth("john", "p:a:ss"))

	res, err := client.Query(&url.URL{
		Path: "/",
	})

	if err != nil {
		t.Fatal(err)
	}

	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Errorf("expected successful authenticated request")
	}
}

func TestClient_WithScheme(t *testing.T) {
	client := NewClient(http.DefaultClient, []string{"localhost:4001"}, WithScheme("https"))
	if got, want := client.Scheme(), "https"; got != want {
		t.Fatalf("unexpected scheme, got %q, want %q", got, want)
	}
}

func TestClient_WithMinTimeout(t *testing.T) {
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		min     time.Duration
		want    time.Duration
	}{
		{name: "shorter timeout is raised", timeout: 30 * time.Second, min: 120 * time.Second, want: 120 * time.Second},
		{name: "longer timeout is kept", timeout: 10 * time.Minute, min: 120 * time.Second, want: 10 * time.Minute},
		{name: "no timeout is kept", timeout: 0, min: 120 * time.Second, want: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient(&http.Client{Timeout: tt.timeout}, []string{"localhost:4001"})
			got := client.WithMinTimeout(tt.min)
			if got.Timeout != tt.want {
				t.Fatalf("unexpected timeout: got %s, want %s", got.Timeout, tt.want)
			}
			if client.Timeout != tt.timeout {
				t.Fatalf("receiver timeout was modified: got %s, want %s", client.Timeout, tt.timeout)
			}
		})
	}
}
