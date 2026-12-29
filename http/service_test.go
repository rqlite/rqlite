package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rqlite/rqlite/v10/auth"
	_ "github.com/rqlite/rqlite/v10/cdc" // Register CDC metrics for the console metadata test.
	cluster "github.com/rqlite/rqlite/v10/cluster/proto"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/http/console"
	"github.com/rqlite/rqlite/v10/metrics"
	"github.com/rqlite/rqlite/v10/proxy"
	"github.com/rqlite/rqlite/v10/queue"
	"github.com/rqlite/rqlite/v10/store"
)

func Test_ResponseJSONMarshal(t *testing.T) {
	resp := NewResponse()
	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("error JSON marshaling empty Response: %s", err.Error())
	}
	if exp, got := `{"results":[]}`, string(b); exp != got {
		t.Fatalf("Incorrect marshal, exp: %s, got: %s", exp, got)
	}

	resp = NewResponse()
	resp.Results.ExecuteQueryResponse = []*command.ExecuteQueryResponse{
		{
			Result: &command.ExecuteQueryResponse_E{
				E: &command.ExecuteResult{
					LastInsertId: 39,
					RowsAffected: 45,
					Time:         1234,
				},
			},
		},
	}

	b, err = json.Marshal(resp)
	if err != nil {
		t.Fatalf("failed to JSON marshal empty Response: %s", err)
	}
	if exp, got := `{"results":[{"last_insert_id":39,"rows_affected":45,"time":1234}]}`, string(b); exp != got {
		t.Fatalf("Incorrect marshal, exp: %s, got: %s", exp, got)
	}

	resp = NewResponse()
	resp.Results.QueryRows = []*command.QueryRows{{
		Columns: []string{"id", "name"},
		Types:   []string{"int", "string"},
	}}
	b, err = json.Marshal(resp)
	if err != nil {
		t.Fatalf("failed to JSON marshal empty Response: %s", err)
	}
	if exp, got := `{"results":[{"columns":["id","name"],"types":["int","string"]}]}`, string(b); exp != got {
		t.Fatalf("Incorrect marshal, exp: %s, got: %s", exp, got)
	}

	resp = NewResponse()
	resp.Results.QueryRows = []*command.QueryRows{{
		Columns: []string{"id", "name"},
		Types:   []string{"int", "string"},
		Values: []*command.Values{
			{
				Parameters: []*command.Parameter{
					{
						Value: &command.Parameter_S{
							S: "fiona",
						},
					},
					{
						Value: &command.Parameter_I{
							I: 5,
						},
					},
				},
			},
		},
	}}
	b, err = json.Marshal(resp)
	if err != nil {
		t.Fatalf("failed to JSON marshal empty Response: %s", err)
	}
	if exp, got := `{"results":[{"columns":["id","name"],"types":["int","string"],"values":[["fiona",5]]}]}`, string(b); exp != got {
		t.Fatalf("Incorrect marshal, exp: %s, got: %s", exp, got)
	}
}

func Test_NewService(t *testing.T) {
	store := &MockStore{}
	cluster := &mockClusterService{}
	cred := &mockCredentialStore{HasPermOK: true}
	s := New("127.0.0.1:0", store, cluster, proxy.New(store, cluster), cred)
	if s == nil {
		t.Fatalf("failed to create new service")
	}
	if s.HTTPS() {
		t.Fatalf("expected service to report not HTTPS")
	}
}

func Test_HasVersionHeader(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	s.BuildInfo = map[string]any{
		"version": "the version",
	}
	url := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("failed to make request")
	}

	if resp.Header.Get("X-RQLITE-VERSION") != "the version" {
		t.Fatalf("incorrect build version present in HTTP response header")
	}
}

// Test_HasAllowOriginHeader verifies that the service sends an allow-origin
// header only after an origin is configured.
func Test_HasAllowOriginHeader(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	url := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("failed to make request")
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("incorrect allow-origin present in HTTP response header")
	}

	if err := s.SetAllowOrigin("https://www.philipotoole.com"); err != nil {
		t.Fatal(err)
	}
	resp, err = client.Get(url)
	if err != nil {
		t.Fatalf("failed to make request")
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "https://www.philipotoole.com" {
		t.Fatalf("incorrect allow-origin in HTTP response header")
	}
}

// Test_SetAllowOriginInvalid verifies that an invalid origin returns an error
// and leaves the previous origin trusted.
func Test_SetAllowOriginInvalid(t *testing.T) {
	const trustedSite = "https://app.example.org"
	for _, tc := range []struct {
		name, invalidOrigin string
	}{
		{"opaque origin", "null"},
		{"missing scheme", "example.org"},
		{"missing host", "https://"},
		{"path", "https://example.org/path"},
		{"query", "https://example.org?q=1"},
		{"fragment", "https://example.org#section"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &MockStore{}
			s := New("", m, nil, proxy.New(m, nil), nil)
			if err := s.SetAllowOrigin(trustedSite); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAllowOrigin(tc.invalidOrigin); err == nil {
				t.Fatalf("expected an error for origin %q", tc.invalidOrigin)
			}
			if got := s.AllowOrigin(); got != trustedSite {
				t.Fatalf("allowed origin is %q, want %q", got, trustedSite)
			}

			r := httptest.NewRequest(http.MethodPost, "/db/execute", strings.NewReader(`["SELECT 1"]`))
			r.Header.Set("Origin", trustedSite)
			r.Header.Set("Sec-Fetch-Site", "cross-site")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("previously trusted origin got %d, want 200", w.Code)
			}
		})
	}
}

// Test_CrossOriginProtection verifies that cross-origin browser writes are
// rejected before authentication, even when the browser sends valid credentials.
func Test_CrossOriginProtection(t *testing.T) {
	const nodeOrigin = "http://db.example.com:4001"
	const evilSite = "https://evil.example.org"
	for _, tc := range []struct {
		name, method, path, body      string
		requestOrigin, fetchSiteValue string
		statusExp                     int
	}{
		{"execute", "POST", "/db/execute", "INSERT INTO t VALUES (1)", evilSite, "cross-site", http.StatusForbidden},
		{"queued execute", "POST", "/db/execute?queue", `["INSERT INTO t VALUES (1)"]`, evilSite, "cross-site", http.StatusForbidden},
		{"request", "POST", "/db/request", `["INSERT INTO t VALUES (1)"]`, evilSite, "", http.StatusForbidden},
		{"fetch metadata only", "POST", "/db/execute", "SELECT 1", "", "cross-site", http.StatusForbidden},
		{"same site", "POST", "/db/execute", "SELECT 1", "http://app.example.com", "same-site", http.StatusForbidden},
		{"different port", "POST", "/db/execute", "SELECT 1", "http://db.example.com:8000", "", http.StatusForbidden},
		{"opaque origin", "POST", "/db/execute", "SELECT 1", "null", "", http.StatusForbidden},
		{"cluster change", "DELETE", "/remove", `{"id":"n1"}`, evilSite, "cross-site", http.StatusForbidden},
		{"same origin", "POST", "/db/execute", "SELECT 1", nodeOrigin, "same-origin", http.StatusOK},
		{"matching host", "POST", "/db/execute", "SELECT 1", nodeOrigin, "", http.StatusOK},
		{"non-browser", "POST", "/db/execute", "SELECT 1", "", "", http.StatusOK},
		{"navigation", "GET", "/console/", "", evilSite, "cross-site", http.StatusOK},
		{"head", "HEAD", "/console/", "", evilSite, "cross-site", http.StatusOK},
		{"preflight", "OPTIONS", "/db/execute", "", evilSite, "cross-site", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creds := &mockCredentialStore{aaFunc: func(user, password, perm string) bool {
				if tc.statusExp == http.StatusForbidden {
					t.Errorf("request reached permission check for %s", perm)
				}
				return user == "operator" && password == "secret"
			}}
			m := &MockStore{}
			s := New("", m, nil, proxy.New(m, nil), creds)
			r := httptest.NewRequest(tc.method, nodeOrigin+tc.path, strings.NewReader(tc.body))
			r.SetBasicAuth("operator", "secret")
			r.Header.Set("Content-Type", "text/plain")
			if tc.requestOrigin != "" {
				r.Header.Set("Origin", tc.requestOrigin)
			}
			if tc.fetchSiteValue != "" {
				r.Header.Set("Sec-Fetch-Site", tc.fetchSiteValue)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != tc.statusExp {
				t.Fatalf("got %d, want %d: %s", w.Code, tc.statusExp, w.Body.String())
			}
		})
	}
}

// Test_CrossOriginTrust verifies that changing or clearing the allowed origin
// revokes the previous site's access, even when authentication is disabled.
func Test_CrossOriginTrust(t *testing.T) {
	const originalSite = "https://app.example.org"
	const replacementSite = "https://new-app.example.org"
	const evilSite = "https://evil.example.org"

	// Reuse the service to check that replacing or clearing the origin revokes trust.
	m := &MockStore{}
	s := New("", m, nil, proxy.New(m, nil), nil)
	for _, tc := range []struct {
		allowedOrigin, requestOrigin, fetchSiteValue string
		statusExp                                    int
	}{
		{"", originalSite, "cross-site", http.StatusForbidden},
		{originalSite, originalSite, "cross-site", http.StatusOK},
		{originalSite, evilSite, "cross-site", http.StatusForbidden},
		{replacementSite, originalSite, "cross-site", http.StatusForbidden},
		{replacementSite, replacementSite, "", http.StatusOK},
		{"", replacementSite, "", http.StatusForbidden},
		{"*", evilSite, "cross-site", http.StatusForbidden},
	} {
		if err := s.SetAllowOrigin(tc.allowedOrigin); err != nil {
			t.Fatalf("setting allowed origin %q: %v", tc.allowedOrigin, err)
		}
		r := httptest.NewRequest(http.MethodPost, "/db/execute", strings.NewReader(`["SELECT 1"]`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", tc.requestOrigin)
		if tc.fetchSiteValue != "" {
			r.Header.Set("Sec-Fetch-Site", tc.fetchSiteValue)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.statusExp {
			t.Errorf("allowed origin %q, request origin %q: got %d, want %d", tc.allowedOrigin, tc.requestOrigin, w.Code, tc.statusExp)
		}
		if got := w.Header().Get(AllowOriginHeader); got != tc.allowedOrigin {
			t.Errorf("got %s %q, want %q", AllowOriginHeader, got, tc.allowedOrigin)
		}
	}
}

func Test_Options(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	url := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	req, err := http.NewRequest("OPTIONS", url, nil)
	if err != nil {
		t.Fatalf("failed to create request: %s", err.Error())
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("failed to make request: %s", err.Error())
	}
	if resp.StatusCode != 200 {
		t.Fatalf("failed to get expected 200 for OPTIONS, got %d", resp.StatusCode)
	}

	// Every method the API accepts which needs a CORS preflight must be
	// allowed, or browsers will refuse to send the request.
	allowed := resp.Header.Get("Access-Control-Allow-Methods")
	for _, method := range []string{"OPTIONS", "GET", "POST", "DELETE"} {
		if !slices.Contains(strings.Split(allowed, ", "), method) {
			t.Fatalf("expected %s to be an allowed CORS method, got %q", method, allowed)
		}
	}
}

func Test_HasContentTypeJSON(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	resp, err := client.Get(fmt.Sprintf("http://%s/status", s.Addr().String()))
	if err != nil {
		t.Fatalf("failed to make request")
	}

	h := resp.Header.Get("Content-Type")
	if h != "application/json; charset=utf-8" {
		t.Fatalf("incorrect Content-type in HTTP response: %s", h)
	}
}

func Test_HasContentTypeOctetStream(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	resp, err := client.Get(fmt.Sprintf("http://%s/db/backup", s.Addr().String()))
	if err != nil {
		t.Fatalf("failed to make request")
	}

	h := resp.Header.Get("Content-Type")
	if h != "application/octet-stream" {
		t.Fatalf("incorrect Content-type in HTTP response: %s", h)
	}
}

func Test_HasVersionHeaderUnknown(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	url := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("failed to make request")
	}

	if resp.Header.Get("X-RQLITE-VERSION") != "unknown" {
		t.Fatalf("incorrect build version present in HTTP response header")
	}
}

func Test_LeaderAddrsOK(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "http://bar:5678",
	}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	addr, err := s.LeaderAddr(t.Context())
	if err != nil {
		t.Fatalf("failed to get leader address")
	}
	if addr != "foo:1234" {
		t.Fatalf("incorrect leader address, got: %s", addr)
	}

	addr = s.LeaderAPIAddr(t.Context())
	if addr != "http://bar:5678" {
		t.Fatalf("incorrect leader API address, got: %s", addr)
	}
}

func Test_LeaderAddrsFail(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	_, err := s.LeaderAddr(t.Context())
	if !errors.Is(err, store.ErrLeaderNotFound) {
		t.Fatalf("failed to get expected ErrLeaderNotFound")
	}
}

func Test_404Routes(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}

	resp, err := client.Get(host + "/db/xxx")
	if err != nil {
		t.Fatalf("failed to make request")
	}
	if resp.StatusCode != 404 {
		t.Fatalf("failed to get expected 404, got %d", resp.StatusCode)
	}

	resp, err = client.Post(host+"/xxx", "", nil)
	if err != nil {
		t.Fatalf("failed to make request")
	}
	if resp.StatusCode != 404 {
		t.Fatalf("failed to get expected 404, got %d", resp.StatusCode)
	}

	// pprof is not served unless explicitly enabled.
	for _, path := range []string{
		"/debug/pprof",
		"/debug/pprof/",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
		"/debug/pprof/heap",
	} {
		resp, err = client.Get(host + path)
		if err != nil {
			t.Fatalf("failed to make request")
		}
		if resp.StatusCode != 404 {
			t.Fatalf("failed to get expected 404 for path %s, got %d", path, resp.StatusCode)
		}
	}
}

func Test_405Routes(t *testing.T) {
	type testCase struct {
		method string
		path   string
	}

	tests := []testCase{
		{method: "GET", path: "/db/execute"},
		{method: "GET", path: "/boot"},
		{method: "GET", path: "/db/load"},
		{method: "GET", path: "/db/optimize"},
		{method: "GET", path: "/remove"},
		{method: "POST", path: "/remove"},
		{method: "GET", path: "/demote"},
		{method: "DELETE", path: "/demote"},
		{method: "GET", path: "/promote"},
		{method: "DELETE", path: "/promote"},
		{method: "GET", path: "/snapshot"},
		{method: "POST", path: "/db/backup"},
		{method: "POST", path: "/status"},
		{method: "POST", path: "/nodes"},
		{method: "POST", path: "/licenses"},
	}

	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}

	for _, tc := range tests {
		var resp *http.Response
		var err error

		switch tc.method {
		case "GET":
			resp, err = client.Get(host + tc.path)
		case "POST":
			resp, err = client.Post(host+tc.path, "", nil)
		case "DELETE":
			req, rerr := http.NewRequest("DELETE", host+tc.path, nil)
			if rerr != nil {
				t.Fatalf("failed to build DELETE request: %s", rerr)
			}
			resp, err = client.Do(req)
		default:
			t.Fatalf("unsupported method: %s", tc.method)
		}

		if err != nil {
			t.Fatalf("failed to make request for %s %s", tc.method, tc.path)
		}
		if resp.StatusCode != 405 {
			t.Fatalf("failed to get expected 405 for %s %s, got %d", tc.method, tc.path, resp.StatusCode)
		}
	}
}

func Test_400Routes(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}

	resp, err := client.Get(host + "/db/query?q=")
	if err != nil {
		t.Fatalf("failed to make request")
	}
	if resp.StatusCode != 400 {
		t.Fatalf("failed to get expected 400, got %d", resp.StatusCode)
	}
}

func Test_401Routes_NoBasicAuth(t *testing.T) {
	c := &mockCredentialStore{HasPermOK: false}

	m := &MockStore{}
	n := &mockClusterService{}
	s := New("127.0.0.1:0", m, n, proxy.New(m, n), c)
	s.EnablePprof = true
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	for _, path := range []string{
		"/db/execute",
		"/db/query",
		"/db/request",
		"/db/backup",
		"/db/load",
		"/db/optimize",
		"/boot",
		"/remove",
		"/demote",
		"/promote",
		"/status",
		"/nodes",
		"/leader",
		"/snapshot",
		"/reap",
		"/readyz",
		"/licenses",
		"/debug/vars",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
	} {
		resp, err := client.Get(host + path)
		if err != nil {
			t.Fatalf("failed to make request")
		}
		if resp.StatusCode != 401 {
			t.Fatalf("failed to get expected 401 for path %s, got %d", path, resp.StatusCode)
		}
	}
}

func Test_401Routes_BasicAuthBadPassword(t *testing.T) {
	c := &mockCredentialStore{HasPermOK: false}

	m := &MockStore{}
	n := &mockClusterService{}
	s := New("127.0.0.1:0", m, n, proxy.New(m, n), c)
	s.EnablePprof = true
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}
	for _, path := range []string{
		"/db/execute",
		"/db/query",
		"/db/request",
		"/db/backup",
		"/db/load",
		"/db/optimize",
		"/boot",
		"/status",
		"/nodes",
		"/leader",
		"/snapshot",
		"/reap",
		"/readyz",
		"/debug/vars",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
	} {
		req, err := http.NewRequest("GET", host+path, nil)
		if err != nil {
			t.Fatalf("failed to create request: %s", err.Error())
		}
		req.SetBasicAuth("username1", "password1")

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("failed to make request: %s", err.Error())
		}
		if resp.StatusCode != 401 {
			t.Fatalf("failed to get expected 401 for path %s, got %d", path, resp.StatusCode)
		}
	}
}

func Test_401Routes_BasicAuthBadPerm(t *testing.T) {
	c := &mockCredentialStore{HasPermOK: false}

	m := &MockStore{}
	n := &mockClusterService{}
	s := New("127.0.0.1:0", m, n, proxy.New(m, n), c)
	s.EnablePprof = true
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	client := &http.Client{}

	for _, path := range []string{
		"/db/execute",
		"/db/query",
		"/db/backup",
		"/db/request",
		"/db/load",
		"/db/optimize",
		"/db/sql",
		"/boot",
		"/snapshot",
		"/status",
		"/nodes",
		"/leader",
		"/snapshot",
		"/reap",
		"/readyz",
		"/debug/vars",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
	} {
		req, err := http.NewRequest("GET", host+path, nil)
		if err != nil {
			t.Fatalf("failed to create request: %s", err.Error())
		}
		req.SetBasicAuth("username1", "password1")

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("failed to make request: %s", err.Error())
		}
		if resp.StatusCode != 401 {
			t.Fatalf("failed to get expected 401 for path %s, got %d", path, resp.StatusCode)
		}
	}
}

// Test_Optimize checks the requested limit, the table count returned on success,
// and the response to malformed requests and Store errors.
func Test_Optimize(t *testing.T) {
	for _, tc := range []struct {
		name       string
		query      string
		tables     int
		storeErr   error
		wantStatus int
		wantLimits []int64
	}{
		{"default", "", 3, nil, http.StatusOK, []int64{store.DefaultAnalyzeLimit}},
		{"custom", "?limit=123", 1, nil, http.StatusOK, []int64{123}},
		{"full", "?limit=0", 2, nil, http.StatusOK, []int64{0}},
		{"no-op", "", 0, nil, http.StatusOK, []int64{store.DefaultAnalyzeLimit}},
		{"invalid", "?limit=xyz", 0, nil, http.StatusBadRequest, nil},
		{"invalid limit", "?limit=-1", 0, store.ErrInvalidAnalyzeLimit, http.StatusBadRequest, []int64{-1}},
		{"not ready", "", 0, store.ErrNotReady, http.StatusServiceUnavailable, []int64{store.DefaultAnalyzeLimit}},
		{"follower", "", 0, store.ErrNotLeader, http.StatusServiceUnavailable, []int64{store.DefaultAnalyzeLimit}},
		{"redirect", "?redirect&limit=7", 0, store.ErrNotLeader, http.StatusMovedPermanently, []int64{7}},
		{"failed", "", 0, errors.New("analysis failed"), http.StatusInternalServerError, []int64{store.DefaultAnalyzeLimit}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var limits []int64
			m := &MockStore{leaderAddr: "leader:4002"}
			m.optimizeFn = func(limit int64) (int, error) {
				limits = append(limits, limit)
				return tc.tables, tc.storeErr
			}
			c := &mockClusterService{apiAddr: "http://leader:4001"}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			path := "/db/optimize" + tc.query
			req := httptest.NewRequest(http.MethodPost, path, nil)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, req)
			if w.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d: %s", w.Code, tc.wantStatus, w.Body.String())
			}
			if !slices.Equal(limits, tc.wantLimits) {
				t.Fatalf("Optimize called with %v, want %v", limits, tc.wantLimits)
			}
			if w.Code == http.StatusOK {
				if got := w.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
					t.Fatalf("unexpected content type %q", got)
				}
				want := fmt.Sprintf(`{"tables_optimized":%d}`, tc.tables)
				if got := strings.TrimSpace(w.Body.String()); got != want {
					t.Fatalf("got %s, want %s", got, want)
				}
			} else if strings.Contains(w.Body.String(), "tables_optimized") {
				t.Fatalf("unexpected count on unsuccessful request: %s", w.Body.String())
			}
			if w.Code == http.StatusMovedPermanently && w.Header().Get("Location") != c.apiAddr+path {
				t.Fatalf("unexpected redirect to %q", w.Header().Get("Location"))
			}
		})
	}
}

func Test_SnapshotOK(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	// Set the snapshot function to return OK
	var wg sync.WaitGroup
	wg.Add(1)
	m.snapshotFn = func(n uint64) error {
		defer wg.Done()
		if exp, got := uint64(100), n; exp != got {
			t.Fatalf("expected trailing logs to be %d, got %d", exp, got)
		}
		return nil
	}

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/snapshot?trailing_logs=100", "", nil)
	if err != nil {
		t.Fatalf("failed to make Snapshot request")
	}

	wg.Wait()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for Snapshot, got %d", resp.StatusCode)
	}
}

func Test_ReapOK(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	m.reapFn = func() (int, int, error) {
		defer wg.Done()
		return 3, 2, nil
	}

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/reap", "", nil)
	if err != nil {
		t.Fatalf("failed to make Reap request")
	}

	wg.Wait()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for Reap, got %d", resp.StatusCode)
	}

	var result map[string]int
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode Reap response: %s", err)
	}
	if result["snapshots_reaped"] != 3 {
		t.Fatalf("expected 3 snapshots reaped, got %d", result["snapshots_reaped"])
	}
	if result["wals_checkpointed"] != 2 {
		t.Fatalf("expected 2 WALs checkpointed, got %d", result["wals_checkpointed"])
	}
}

// Test_WritesPinTime tests that statements sent to /db/execute and
// /db/request reach the Store unmodified, each carrying the time it was
// received, in a request which asks for that time to be pinned unless told
// otherwise.
func Test_WritesPinTime(t *testing.T) {
	var req *command.Request
	m := &MockStore{leaderAddr: "foo:1234"}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		req = er.Request
		return nil, 0, nil
	}
	m.requestFn = func(eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		req = eqr.Request
		return nil, 0, 0, nil
	}
	c := &mockClusterService{}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	sqls := []string{
		`INSERT INTO foo VALUES(datetime('now')) RETURNING *`,
		`EXPLAIN INSERT INTO foo VALUES(datetime(?))`,
	}
	jsonBody := fmt.Sprintf(`[%q, [%q, "now"]]`, sqls[0], sqls[1])
	textBody := sqls[0]

	for _, tt := range []struct {
		path        string
		contentType string
		pinTime     bool
	}{
		{"/db/execute", "application/json", true},
		{"/db/execute?norwtime", "application/json", false},
		{"/db/execute?noparse", "application/json", true},
		{"/db/execute?noparse&norwtime", "application/json", false},
		{"/db/execute", "text/plain", true},
		{"/db/execute?norwtime", "text/plain", false},
		// Queued statements are always pinned.
		{"/db/execute?queue&wait", "application/json", true},
		{"/db/execute?queue&wait&norwtime", "application/json", true},
		{"/db/request", "application/json", true},
		{"/db/request?norwtime", "application/json", false},
		{"/db/request?noparse", "application/json", true},
		{"/db/request?noparse&norwtime", "application/json", false},
	} {
		t.Run(tt.path+" "+tt.contentType, func(t *testing.T) {
			body, expSQLs := jsonBody, sqls
			if tt.contentType == "text/plain" {
				body, expSQLs = textBody, sqls[:1]
			}

			req = nil
			before := time.Now().UnixNano()
			resp, err := http.Post(host+tt.path, tt.contentType, strings.NewReader(body))
			if err != nil {
				t.Fatalf("failed to make request: %s", err)
			}
			resp.Body.Close()
			after := time.Now().UnixNano()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("failed to get expected StatusOK, got %d", resp.StatusCode)
			}

			if req == nil {
				t.Fatalf("no request reached the Store")
			}
			if req.PinTime != tt.pinTime {
				t.Fatalf("wrong PinTime on request, exp %t, got %t", tt.pinTime, req.PinTime)
			}
			if len(req.Statements) != len(expSQLs) {
				t.Fatalf("wrong number of statements reached the Store, exp %d, got %d", len(expSQLs), len(req.Statements))
			}
			last := before
			for i, stmt := range req.Statements {
				if stmt.Sql != expSQLs[i] {
					t.Fatalf("statement %d was changed, exp %s, got %s", i, expSQLs[i], stmt.Sql)
				}
				// The HTTP layer leaves RETURNING and EXPLAIN detection to SQLite.
				if stmt.ForceQuery || stmt.SqlExplain {
					t.Fatalf("HTTP classified statement %d: %v", i, stmt)
				}
				// Each statement is stamped in turn with the time of this node,
				// whether or not that time is to be pinned.
				ts := stmt.GetTimestamp().GetUnixNano()
				if ts < last || ts > after {
					t.Fatalf("statement %d has timestamp %d, which is not between %d and %d", i, ts, last, after)
				}
				last = ts
			}
			if tt.contentType != "text/plain" {
				if got := req.Statements[1].GetParameters()[0].GetS(); got != "now" {
					t.Fatalf("parameter was changed, exp now, got %s", got)
				}
			}
		})
	}
}

// Test_WritesSeedRandom tests that every request sent to /db/execute and
// /db/request reaches the Store with its statements unmodified, carrying a
// seed of its own, and asks for the seed to be used unless told otherwise.
func Test_WritesSeedRandom(t *testing.T) {
	var req *command.Request
	m := &MockStore{leaderAddr: "foo:1234"}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		req = er.Request
		return nil, 0, nil
	}
	m.requestFn = func(eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		req = eqr.Request
		return nil, 0, 0, nil
	}
	c := &mockClusterService{}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	const sql = `INSERT INTO foo VALUES(random(), randomblob(16))`
	jsonBody := fmt.Sprintf(`[%q]`, sql)
	textBody := sql

	var lastSeed []byte
	for _, tt := range []struct {
		path        string
		contentType string
		pinRandom   bool
	}{
		{"/db/execute", "application/json", true},
		{"/db/execute?norwrandom", "application/json", false},
		{"/db/execute?noparse", "application/json", true},
		{"/db/execute?noparse&norwrandom", "application/json", false},
		{"/db/execute", "text/plain", true},
		{"/db/execute?norwrandom", "text/plain", false},
		// Queued requests are always seeded.
		{"/db/execute?queue&wait", "application/json", true},
		{"/db/execute?queue&wait&norwrandom", "application/json", true},
		{"/db/request", "application/json", true},
		{"/db/request?norwrandom", "application/json", false},
		{"/db/request?noparse", "application/json", true},
		{"/db/request?noparse&norwrandom", "application/json", false},
	} {
		t.Run(tt.path+" "+tt.contentType, func(t *testing.T) {
			body := jsonBody
			if tt.contentType == "text/plain" {
				body = textBody
			}

			req = nil
			resp, err := http.Post(host+tt.path, tt.contentType, strings.NewReader(body))
			if err != nil {
				t.Fatalf("failed to make request: %s", err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("failed to get expected StatusOK, got %d", resp.StatusCode)
			}

			if req == nil {
				t.Fatalf("no request reached the Store")
			}
			if len(req.Statements) != 1 || req.Statements[0].Sql != sql {
				t.Fatalf("statement was changed, exp %s, got %v", sql, req.Statements)
			}
			if req.PinRandom != tt.pinRandom {
				t.Fatalf("wrong PinRandom on request, exp %t, got %t", tt.pinRandom, req.PinRandom)
			}
			// The request carries a seed whether or not it is to be used.
			if len(req.RandomSeed) != 32 {
				t.Fatalf("wrong seed length on request, exp 32, got %d", len(req.RandomSeed))
			}
			if bytes.Equal(req.RandomSeed, lastSeed) {
				t.Fatalf("request has the same seed as the request before it")
			}
			lastSeed = req.RandomSeed
		})
	}
}

func Test_QueryTimeBehaviorUnchanged(t *testing.T) {
	const query = "SELECT datetime('now', 'subsec')"
	for _, level := range []string{"none", "weak", "linearizable", "strong", "auto"} {
		for _, flags := range []string{"", "&norwtime", "&noparse"} {
			t.Run(level+flags, func(t *testing.T) {
				var got *command.QueryRequest
				m := &MockStore{}
				m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
					got = qr
					return nil, 0, nil
				}
				c := &mockClusterService{}
				s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
				r := httptest.NewRequest(http.MethodPost, "/db/query?level="+level+flags, strings.NewReader(`["`+query+`"]`))
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if w.Code != http.StatusOK || got == nil {
					t.Fatalf("query did not reach the Store: %d %s", w.Code, w.Body.String())
				}
				if got.Request.PinTime {
					t.Fatal("/db/query enabled time pinning")
				}
				if got.Request.PinRandom {
					t.Fatal("/db/query enabled random seeding")
				}
				stmt := got.Request.Statements[0]
				if stmt.GetTimestamp().GetUnixNano() == 0 {
					t.Fatal("JSON query parser did not stamp the statement")
				}
				if level == "strong" && flags == "" {
					if stmt.Sql == query || strings.Contains(stmt.Sql, "'now'") {
						t.Fatalf("strong query lost existing time rewriting: %s", stmt.Sql)
					}
				} else if stmt.Sql != query {
					t.Fatalf("query unexpectedly rewritten: %s", stmt.Sql)
				}
			})
		}
	}
}

func Test_ReadOnlyStrongRequestPinsTime(t *testing.T) {
	const query = "SELECT datetime('now', 'subsec')"
	for _, flags := range []string{"", "&norwtime", "&noparse", "&noparse&norwtime"} {
		t.Run("strong"+flags, func(t *testing.T) {
			var got *command.ExecuteQueryRequest
			m := &MockStore{}
			m.requestFn = func(req *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
				got = req
				return nil, 0, 0, nil
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			r := httptest.NewRequest(http.MethodPost, "/db/request?level=strong"+flags, strings.NewReader(`["`+query+`"]`))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusOK || got == nil {
				t.Fatalf("request did not reach the Store: %d %s", w.Code, w.Body.String())
			}
			if got.Level != command.ConsistencyLevel_STRONG || got.Request.PinTime != !strings.Contains(flags, "norwtime") {
				t.Fatalf("incorrect request options: %v", got)
			}
			stmt := got.Request.Statements[0]
			if stmt.Sql != query || stmt.GetTimestamp().GetUnixNano() == 0 {
				t.Fatalf("expected a stamped, unmodified SELECT: %v", stmt)
			}
		})
	}
}

func Test_QueuedBatchPreservesStatementTimes(t *testing.T) {
	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			database, err := db.Open(t.TempDir()+"/test.db", false, true)
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			if _, err := database.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')))`); err != nil {
				t.Fatal(err)
			}
			captured := make(chan *command.ExecuteRequest, 1)
			finished := make(chan error, 1)
			m := &MockStore{leaderAddr: "foo:1234"}
			m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
				captured <- er
				time.Sleep(20 * time.Millisecond)
				results, err := database.Execute(er.Request, false)
				finished <- err
				return results, 0, err
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			s.DefaultQueueBatchSz = 2
			s.DefaultQueueTimeout = 0 // Only flush when both HTTP requests arrive.
			s.DefaultQueueTx = tx
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			var before, after [2]int64
			for i := range 2 {
				if i == 1 {
					select {
					case <-captured:
						t.Fatal("first HTTP request executed before the batch was full")
					default:
					}
					// Separate the requests by more than SQLite's millisecond precision.
					time.Sleep(10 * time.Millisecond)
				}
				body := fmt.Sprintf(`["INSERT INTO foo(id) VALUES(%d)"]`, i+1)
				r := httptest.NewRequest(http.MethodPost, "/db/execute?queue&norwtime&noparse", strings.NewReader(body))
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				before[i] = time.Now().UnixNano()
				s.ServeHTTP(w, r)
				after[i] = time.Now().UnixNano()
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"sequence_number":`) || strings.Contains(w.Body.String(), `"error"`) {
					t.Fatalf("queued HTTP request failed: %d %s", w.Code, w.Body.String())
				}
			}
			var req *command.Request
			select {
			case er := <-captured:
				req = er.Request
			case <-time.After(5 * time.Second):
				t.Fatal("batch did not reach the Store")
			}
			if !req.PinTime || req.Transaction != tx || len(req.Statements) != 2 {
				t.Fatalf("unexpected batch: %v", req)
			}
			var times [2]time.Time
			for i, stmt := range req.Statements {
				ns := stmt.GetTimestamp().GetUnixNano()
				if ns < before[i] || ns > after[i] {
					t.Fatalf("statement %d lost its HTTP timestamp: %d outside [%d, %d]", i, ns, before[i], after[i])
				}
				times[i] = time.Unix(0, ns)
			}
			if times[0].UnixMilli() == times[1].UnixMilli() {
				t.Fatal("test requests must have distinct millisecond timestamps")
			}
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("batch did not finish executing")
			}
			rows, err := database.QueryStringStmt("SELECT id, ts FROM foo ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 2 {
				t.Fatalf("queued statements did not execute: %v", rows)
			}
			for i, row := range rows[0].Values {
				want := times[i].UTC().Format("2006-01-02 15:04:05.000")
				if row.Parameters[0].GetI() != int64(i+1) || row.Parameters[1].GetS() != want {
					t.Fatalf("statement %d did not execute at its own timestamp %s: %v", i, want, row)
				}
			}
		})
	}
}

func Test_SQLTextPinsEveryStatement(t *testing.T) {
	for _, path := range []string{"/db/execute", "/db/execute?noparse", "/db/load", "/db/load?noparse"} {
		t.Run(path, func(t *testing.T) {
			// Slow each INSERT so that accidentally unpinning between the SQL
			// statements would store a visibly different time.
			cfg := db.NewConfig(db.ConnConfig{UpdateHook: func(*command.UpdateHookEvent) error {
				time.Sleep(20 * time.Millisecond)
				return nil
			}}, true)
			database, err := db.OpenWithConfig(t.TempDir()+"/test.db", cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			var req *command.Request
			m := &MockStore{leaderAddr: "foo:1234"}
			m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
				req = er.Request
				// The HTTP timestamp must survive a delay before execution too.
				time.Sleep(20 * time.Millisecond)
				rows, err := database.Execute(req, false)
				return rows, 0, err
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			body := `CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')));
				INSERT INTO foo(id) VALUES(1); INSERT INTO foo(id) VALUES(2);`
			r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			r.Header.Set("Content-Type", "text/plain")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
			}
			if req == nil || !req.PinTime || len(req.Statements) != 1 || req.Statements[0].Sql != body {
				t.Fatalf("expected one pinned SQL-text statement, got %v", req)
			}
			ts := req.Statements[0].GetTimestamp().GetUnixNano()
			if ts == 0 {
				t.Fatal("SQL text was not stamped")
			}
			rows, err := database.QueryStringStmt("SELECT id, ts FROM foo ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 2 {
				t.Fatalf("SQL text did not execute completely: %v; HTTP response: %s", rows, w.Body.String())
			}
			want := time.Unix(0, ts).UTC().Format("2006-01-02 15:04:05.000")
			for i, row := range rows[0].Values {
				if row.Parameters[0].GetI() != int64(i+1) || row.Parameters[1].GetS() != want {
					t.Fatalf("row %d did not use the HTTP timestamp %s: %v", i, want, row)
				}
			}
			if got := w.Body.String(); strings.Contains(got, `"error"`) {
				t.Fatalf("SQL text returned an error: %s", got)
			}
		})
	}
}

func Test_LoadOK(t *testing.T) {
	var req *command.Request
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		req = er.Request
		return nil, 0, nil
	}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	before := time.Now().UnixNano()
	resp, err := client.Post(host+"/db/load", "application/octet-stream", strings.NewReader("SELECT"))
	if err != nil {
		t.Fatalf("failed to make load request")
	}
	defer resp.Body.Close()
	after := time.Now().UnixNano()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for load, got %d, %s", resp.StatusCode, mustReadBody(t, resp))
	}
	if exp, got := `{"results":[]}`, mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got %s", exp, got)
	}

	// The SQL reaches the Store as it was sent, carrying the time at which
	// this node received it, in a request which asks for that time to be
	// pinned.
	if req == nil || len(req.Statements) != 1 || req.Statements[0].Sql != "SELECT" {
		t.Fatalf("unexpected request reached the Store: %v", req)
	}
	if ts := req.Statements[0].GetTimestamp().GetUnixNano(); ts < before || ts > after {
		t.Fatalf("statement has timestamp %d, which is not between %d and %d", ts, before, after)
	}
	if !req.PinTime {
		t.Fatalf("request does not ask for the time to be pinned")
	}

	// The request also carries a seed, and asks for it to be used.
	if len(req.RandomSeed) != 32 {
		t.Fatalf("wrong seed length on request, exp 32, got %d", len(req.RandomSeed))
	}
	if !req.PinRandom {
		t.Fatalf("request does not ask for the seed to be used")
	}

	// The request does not ask for it if told not to.
	resp, err = client.Post(host+"/db/load?norwtime", "application/octet-stream", strings.NewReader("SELECT"))
	if err != nil {
		t.Fatalf("failed to make load request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for load, got %d, %s", resp.StatusCode, mustReadBody(t, resp))
	}
	if req.PinTime {
		t.Fatalf("request asks for the time to be pinned though told not to")
	}

	resp, err = client.Post(host+"/db/load?norwrandom", "application/octet-stream", strings.NewReader("SELECT"))
	if err != nil {
		t.Fatalf("failed to make load request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for load, got %d, %s", resp.StatusCode, mustReadBody(t, resp))
	}
	if req.PinRandom {
		t.Fatalf("request asks for the seed to be used though told not to")
	}
}

func Test_LoadFlagsNoLeader(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "http://1.2.3.4:999",
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)

	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	testData, err := os.ReadFile("testdata/load.db")
	if err != nil {
		t.Fatalf("failed to load test SQLite data")
	}

	m.loadFn = func(lr *command.LoadRequest) error {
		return store.ErrNotLeader
	}

	clusterLoadCalled := false
	c.loadFn = func(lc *command.LoadRequest, nodeAddr string, timeout time.Duration) error {
		clusterLoadCalled = true
		if !bytes.Equal(lc.Data, testData) {
			t.Fatalf("wrong data passed to cluster load")
		}
		return nil
	}

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/db/load", "application/octet-stream", bytes.NewReader(testData))
	if err != nil {
		t.Fatalf("failed to make load request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for load, got %d", resp.StatusCode)
	}

	if !clusterLoadCalled {
		t.Fatalf("cluster load was not called")
	}

	if exp, got := `{"results":[]}`, mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got %s", exp, got)
	}
}

func Test_LoadRemoteError(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "http://1.2.3.4:999",
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)

	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	testData, err := os.ReadFile("testdata/load.db")
	if err != nil {
		t.Fatalf("failed to load test SQLite data")
	}

	m.loadFn = func(br *command.LoadRequest) error {
		return store.ErrNotLeader
	}
	clusterLoadCalled := false
	c.loadFn = func(lr *command.LoadRequest, addr string, t time.Duration) error {
		clusterLoadCalled = true
		return fmt.Errorf("the load failed")
	}

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/db/load", "application/octet-stream", bytes.NewReader(testData))
	if err != nil {
		t.Fatalf("failed to make load request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("failed to get expected StatusInternalServerError for load, got %d", resp.StatusCode)
	}

	if !clusterLoadCalled {
		t.Fatalf("cluster load was not called")
	}

	if exp, got := "the load failed\n", mustReadBody(t, resp); exp != got {
		t.Fatalf(`incorrect response body, exp: "%s", got: "%s"`, exp, got)
	}
}

func Test_Boot(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "http://1.2.3.4:999",
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	testData, err := os.ReadFile("testdata/load.db")
	if err != nil {
		t.Fatalf("failed to load test SQLite data")
	}

	readFromCalled := false
	m.readFromFn = func(r io.Reader) (int64, error) {
		// read all data from r and compare to the data in testData
		b, err := io.ReadAll(r)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(b, testData) {
			t.Fatalf("wrong data passed to ReadFrom")
		}
		readFromCalled = true
		return int64(len(b)), nil
	}

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/boot", "application/octet-stream", bytes.NewReader(testData))
	if err != nil {
		t.Fatalf("failed to make boot request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for boot, got %d", resp.StatusCode)
	}

	if !readFromCalled {
		t.Fatalf("ReadFrom was not called")
	}
}

func Test_getSubJSON_PreservesNumbers(t *testing.T) {
	input := []byte(`{"store":{"index":9007199254740993,"max":18446744073709551615}}`)
	for _, tc := range []struct{ key, want string }{
		{"store.index", "9007199254740993"},
		{"store.max", "18446744073709551615"},
		{"store", `{"index":9007199254740993,"max":18446744073709551615}`},
	} {
		t.Run(tc.key, func(t *testing.T) {
			got, err := getSubJSON(input, tc.key)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func Test_getSubJSON_RejectsTrailingData(t *testing.T) {
	for _, input := range []string{`{"store":1} {}`, `{"store":1} junk`} {
		if _, err := getSubJSON([]byte(input), "store"); err == nil {
			t.Fatalf("expected error for %q", input)
		}
	}
}

// TestMetricsSamples checks that a client can poll from its last timestamp
// without duplicating samples or missing a sample when the ring wraps.
func TestMetricsSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Use a fractional start time so rounding a timestamp would repeat a sample.
		time.Sleep(123_456_789 * time.Nanosecond)
		start := time.Now().UTC()
		cfg := metrics.Config{NodeID: "node1", Capacity: 3, Interval: time.Second}
		unregister, err := metrics.RegisterSource(store.New(&store.Config{}, nil).RaftMetrics())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(unregister)
		sampler, err := metrics.NewSampler(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := New("", nil, nil, nil, nil)
		s.MetricsSampler = sampler
		s.CDCEnabled = true

		if got := fetchSamples(t, s, ""); len(got) != 0 {
			t.Fatal("expected an empty array before sampling starts")
		}

		// A closed store should leave the other namespaces available at startup.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			if err := sampler.Run(ctx); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		first := fetchSamples(t, s, "?pretty")
		if len(first) != 1 || first[0].Errors["raft"] != store.ErrNotOpen.Error() || first[0].Values["http"] == nil {
			t.Fatalf("unexpected startup sample: %v", first)
		}

		// Poll twice at the same timestamp, first before and then after new data arrives.
		cursor := "?since=" + url.QueryEscape(first[0].Timestamp.Format(time.RFC3339Nano))
		if got := fetchSamples(t, s, cursor); len(got) != 0 {
			t.Fatal("poll repeated the previous sample")
		}
		time.Sleep(2 * cfg.Interval)
		synctest.Wait()
		got := fetchSamples(t, s, cursor)
		if len(got) != 2 || !got[0].Timestamp.Equal(start.Add(cfg.Interval)) || !got[1].Timestamp.Equal(start.Add(2*cfg.Interval)) {
			t.Fatalf("unexpected incremental samples: %v", got)
		}

		// Once the cursor has been evicted, return everything still available.
		time.Sleep(cfg.Interval)
		synctest.Wait()
		got = fetchSamples(t, s, cursor)
		if len(got) != cfg.Capacity {
			t.Fatalf("got %d samples after wrap, want %d", len(got), cfg.Capacity)
		}
		for i, sample := range got {
			if !sample.Timestamp.Equal(start.Add(time.Duration(i+1) * cfg.Interval)) {
				t.Fatalf("sample %d out of order: %v", i, sample.Timestamp)
			}
		}

		// Between ticks, at returns the earlier reading and since starts with the next.
		between := url.QueryEscape(got[0].Timestamp.Add(time.Nanosecond).Format(time.RFC3339Nano))
		at := fetchSamples(t, s, "?at="+between)
		newer := fetchSamples(t, s, "?since="+between)
		if len(at) != 1 || !at[0].Timestamp.Equal(got[0].Timestamp) || len(newer) != 2 || !newer[0].Timestamp.Equal(got[1].Timestamp) {
			t.Fatalf("incorrect boundary at %s", between)
		}

		// Even without another write, a poll must discard expired samples.
		cancel()
		synctest.Wait()
		time.Sleep(metrics.DefaultMaxAge + time.Nanosecond)
		if got := fetchSamples(t, s, cursor); len(got) != 0 {
			t.Fatal("poll returned expired samples")
		}
	})
}

// TestMetricsMetadata checks that clients can interpret samples without
// splitting dotted names or waiting for every source to become available.
func TestMetricsMetadata(t *testing.T) {
	// The sampler hasn't run, so a response derived from live samples would be empty.
	st := store.New(&store.Config{}, nil)
	for _, src := range []metrics.Source{st.RaftMetrics(), st.FileMetrics()} {
		unregister, err := metrics.RegisterSource(src)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(unregister)
	}
	sampler, err := metrics.NewSampler(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	s := New("", nil, nil, nil, nil)
	s.MetricsSampler = sampler
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics/metadata?pretty", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "\n    ") {
		t.Fatalf("expected indented metadata, got %d: %s", w.Code, w.Body)
	}

	// Check the exact keys the console will use to look up a sample's units and type.
	var defs map[string]map[string]map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &defs); err != nil {
		t.Fatal(err)
	}
	if defs["runtime"]["memstats.HeapAlloc"]["unit"] != metrics.Bytes ||
		defs["raft"]["role"]["type"] != string(metrics.Info) ||
		defs["http"]["queries"]["type"] != string(metrics.Counter) {
		t.Fatal("missing runtime, Raft or HTTP metadata")
	}
	for _, d := range sampler.Definitions() {
		f := defs[d.Namespace][d.Name]
		if f["type"] != string(d.Type) || f["unit"] != d.Unit || f["description"] != d.Description {
			t.Errorf("unexpected definition for %s.%s: %v", d.Namespace, d.Name, f)
		}
	}

	// Check every card, chart and footer against the node's actual metric definitions.
	data, err := console.Assets.ReadFile("static/monitoring.json")
	if err != nil {
		t.Fatal(err)
	}
	type reading struct {
		Metric  string
		Sum     []string
		Kind    string
		Sub     string
		SubKind string
	}
	var layout map[string]struct {
		Cards  []reading
		Charts []struct {
			Kind   string
			Series []reading
		}
		Counters []reading
	}
	if err := json.Unmarshal(data, &layout); err != nil {
		t.Fatal(err)
	}
	units := map[string]string{
		"": metrics.Count, "info": metrics.Count, "count": metrics.Count, "rate": metrics.Count,
		"bytes": metrics.Bytes, "bytesRate": metrics.Bytes, "ms": "ms", "us": "us",
	}
	check := func(ref, kind string) {
		namespace, name, _ := strings.Cut(ref, "/")
		d := defs[namespace][name]
		if d == nil {
			t.Errorf("dashboard references unknown metric %q", ref)
			return
		}
		unit, ok := units[kind]
		if !ok {
			t.Errorf("unknown dashboard format %q for %s", kind, ref)
		} else if d["unit"] != unit {
			t.Errorf("dashboard expects unit %q for %s, got %q", unit, ref, d["unit"])
		}
		if (kind == "info") != (d["type"] == string(metrics.Info)) {
			t.Errorf("dashboard format %q does not match %s type %q", kind, ref, d["type"])
		}
		// Raft's applied index is a gauge that advances as entries are applied.
		if (kind == "rate" || kind == "bytesRate") && ref != "raft/applied_index" && d["type"] != string(metrics.Counter) {
			t.Errorf("expected a counter for the rate of %s, got %s", ref, d["type"])
		}
	}
	sub := regexp.MustCompile(`\{([^}]+)\}`)
	checkReading := func(r reading, kind string) {
		if len(r.Sum) == 0 {
			check(r.Metric, kind)
		}
		for _, ref := range r.Sum {
			check(ref, kind)
		}
		for _, match := range sub.FindAllStringSubmatch(r.Sub, -1) {
			check(match[1], r.SubKind)
		}
	}
	for _, group := range layout {
		for _, chart := range group.Charts {
			for _, series := range chart.Series {
				checkReading(series, chart.Kind)
			}
		}
		for _, r := range append(group.Cards, group.Counters...) {
			checkReading(r, r.Kind)
		}
	}
}

// TestMetricsRequests checks access control and errors for both metrics endpoints.
func TestMetricsRequests(t *testing.T) {
	// A user with only status permission should be able to read both endpoints.
	creds := &mockCredentialStore{aaFunc: func(user, password, perm string) bool {
		return user == "reader" && perm == auth.PermStatus
	}}
	s := New("", nil, nil, nil, creds)
	sampler, err := metrics.NewSampler(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/metrics/samples", "/metrics/metadata"} {
		s.MetricsSampler = nil
		r := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("%s: unauthenticated request got %d", path, w.Code)
		}

		// Authenticate before revealing whether the node has a sampler.
		r.SetBasicAuth("reader", "")
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: missing sampler got %d", path, w.Code)
		}
		s.MetricsSampler = sampler
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("%s: status permission got %d", path, w.Code)
		}
		r.Method = http.MethodPost
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusMethodNotAllowed || w.Header().Get("Allow") != http.MethodGet {
			t.Errorf("%s: POST got %d, Allow %q", path, w.Code, w.Header().Get("Allow"))
		}
	}

	// A valid point lookup with no match differs from a malformed filter.
	for _, tc := range []struct {
		query     string
		statusExp int
	}{
		{"at=", http.StatusBadRequest},
		{"since=", http.StatusBadRequest},
		{"at=bad", http.StatusBadRequest},
		{"since=bad", http.StatusBadRequest},
		{"at=2026-01-01T00:00:00Z&since=2026-01-01T00:00:00Z", http.StatusBadRequest},
		{"at=2026-01-01T00:00:00Z", http.StatusNotFound},
	} {
		r := httptest.NewRequest(http.MethodGet, "/metrics/samples?"+tc.query, nil)
		r.SetBasicAuth("reader", "")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.statusExp {
			t.Errorf("%s: got %d, want %d", tc.query, w.Code, tc.statusExp)
		}
	}
}

func Test_RegisterStatus(t *testing.T) {
	var stats *mockStatusReporter
	m := &MockStore{}
	c := &mockClusterService{}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)

	if err := s.RegisterStatus("foo", stats); err != nil {
		t.Fatalf("failed to register statusReporter: %s", err.Error())
	}

	if err := s.RegisterStatus("foo", stats); err == nil {
		t.Fatal("successfully re-registered statusReporter")
	}
}

func Test_FormRedirect(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:4002",
	}
	c := &mockClusterService{
		apiAddr: "http://foo:4001",
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	req := mustNewHTTPRequest("http://qux:4001")

	rd, err := s.FormRedirect(req)
	if err != nil {
		t.Fatalf("failed to form redirect: %s", err.Error())
	}
	if exp, got := "http://foo:4001", rd; exp != got {
		t.Fatalf("incorrect redirect, exp: %s, got: %s", exp, got)
	}
}

func Test_FormRedirectParam(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:4002",
	}
	c := &mockClusterService{
		apiAddr: "http://foo:4001",
	}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	req := mustNewHTTPRequest("http://qux:4001/db/query?x=y")

	rd, err := s.FormRedirect(req)
	if err != nil {
		t.Fatalf("failed to form redirect: %s", err.Error())
	}

	if exp, got := "http://foo:4001/db/query?x=y", rd; exp != got {
		t.Fatalf("incorrect redirect, exp: %s, got: %s", exp, got)
	}
}

func Test_FormRedirectHTTPS(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:4002",
	}
	c := &mockClusterService{
		apiAddr: "https://foo:4001",
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	req := mustNewHTTPRequest("http://qux:4001")

	rd, err := s.FormRedirect(req)
	if err != nil {
		t.Fatalf("failed to form redirect: %s", err.Error())
	}
	if exp, got := "https://foo:4001", rd; exp != got {
		t.Fatalf("incorrect redirect, exp: %s, got: %s", exp, got)
	}
}

func Test_DoRedirect(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:4002",
	}
	c := &mockClusterService{
		apiAddr: "https://foo:4001",
	}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	req := mustNewHTTPRequest("http://qux:4001")
	qp := mustGetQueryParams(req)

	if s.DoRedirect(nil, req, qp) {
		t.Fatalf("incorrectly redirected")
	}

	req = mustNewHTTPRequest("http://qux:4001/db/query?redirect")
	qp = mustGetQueryParams(req)
	w := httptest.NewRecorder()
	if !s.DoRedirect(w, req, qp) {
		t.Fatalf("incorrectly not redirected")
	}
	if exp, got := http.StatusMovedPermanently, w.Code; exp != got {
		t.Fatalf("incorrect redirect code, exp: %d, got: %d", exp, got)
	}
	// check location header
	if exp, got := "https://foo:4001/db/query?redirect", w.Header().Get("Location"); exp != got {
		t.Fatalf("incorrect redirect location, exp: %s, got: %s", exp, got)
	}
}

func Test_Nodes(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "https://bar:5678",
	}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Get(host + "/nodes")
	if err != nil {
		t.Fatalf("failed to make nodes request")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for nodes, got %d", resp.StatusCode)
	}
}

func Test_RootRedirectToUI(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Get(fmt.Sprintf("http://%s/", s.Addr().String()))
	if err != nil {
		t.Fatalf("failed to make root request")
	}
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("failed to get expected StatusFound for root, got %d", resp.StatusCode)
	}
	if resp.Header["Location"][0] != "/console/" {
		t.Fatalf("received incorrect redirect path")
	}

	resp, err = client.Get(fmt.Sprintf("http://%s", s.Addr().String()))
	if err != nil {
		t.Fatalf("failed to make root request")
	}
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("failed to get expected StatusFound for root, got %d", resp.StatusCode)
	}
	if resp.Header["Location"][0] != "/console/" {
		t.Fatalf("received incorrect redirect path")
	}
}

func Test_Readyz(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{
		apiAddr: "https://bar:5678",
	}

	// Simulate database responding correctly.
	m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
		rows := &command.QueryRows{
			Columns: []string{"value"},
			Types:   []string{"integer"},
			Values: []*command.Values{
				{
					Parameters: []*command.Parameter{
						{
							Value: &command.Parameter_I{
								I: 1,
							},
						},
					},
				},
			},
		}
		return []*command.QueryRows{rows}, 0, nil
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Get(host + "/readyz")
	if err != nil {
		t.Fatalf("failed to make readyz request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for node, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok\n[+]leader ok\n[+]store ok\n[+]db ok", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}

	resp, err = client.Get(host + "/readyz?noleader")
	if err != nil {
		t.Fatalf("failed to make readyz request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}

	m.notReady = true
	m.committedFn = func(timeout time.Duration) (uint64, error) {
		t.Fatal("committedFn should not have been called")
		return 0, nil
	}
	resp, err = client.Get(host + "/readyz")
	if err != nil {
		t.Fatalf("failed to make readyz request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok\n[+]leader ok\n[+]store not ready", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}

	cnt := &atomic.Uint32{}
	m.notReady = false
	m.committedFn = func(timeout time.Duration) (uint64, error) {
		cnt.Store(1)
		return 0, fmt.Errorf("timeout")
	}
	resp, err = client.Get(host + "/readyz?sync")
	if err != nil {
		t.Fatalf("failed to make readyz request with sync set")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok\n[+]leader ok\n[+]store ok\n[+]sync timeout", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}
	if cnt.Load() != 1 {
		t.Fatalf("failed to call committedFn")
	}
	m.notReady = false
	m.committedFn = func(timeout time.Duration) (uint64, error) {
		cnt.Store(2)
		return 0, nil
	}
	resp, err = client.Get(host + "/readyz?sync")
	if err != nil {
		t.Fatalf("failed to make readyz request with sync set")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok\n[+]leader ok\n[+]store ok\n[+]sync ok\n[+]db ok", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}
	if cnt.Load() != 2 {
		t.Fatalf("failed to call committedFn")
	}
}

func Test_ReadyzNoLeader(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Get(host + "/readyz")
	if err != nil {
		t.Fatalf("failed to make readyz request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable, got %d", resp.StatusCode)
	}
	if exp, got := "[+]node ok\n[+]leader does not exist", mustReadBody(t, resp); exp != got {
		t.Fatalf("incorrect response body, exp: %s, got: %s", exp, got)
	}
}

func Test_QueuedExecuteWaitValidatesBody(t *testing.T) {
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`["INSERT INTO foo VALUES(1)"] junk`, http.StatusBadRequest},
		{`["INSERT INTO foo VALUES(1)"] []`, http.StatusBadRequest},
		{`{}`, http.StatusBadRequest},
		{`[42]`, http.StatusBadRequest},
		{`[]`, http.StatusOK},
		{`null`, http.StatusOK},
		{"  null \n\t", http.StatusOK},
		{`null junk`, http.StatusBadRequest},
		{`null []`, http.StatusBadRequest},
	} {
		t.Run(tc.body, func(t *testing.T) {
			s := New("", nil, nil, nil, nil)
			s.stmtQueue = queue.New[*command.Statement](1, 1, 0)
			defer s.stmtQueue.Close()
			done := make(chan struct{})
			defer close(done)
			go func() {
				select {
				case req := <-s.stmtQueue.C:
					req.Close()
				case <-done:
				}
			}()
			rr := httptest.NewRecorder()
			s.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/db/execute?queue&wait&noleader&timeout=1s", strings.NewReader(tc.body)))
			if rr.Code != tc.status {
				t.Fatalf("status=%d, want %d; body: %s", rr.Code, tc.status, rr.Body)
			}

			// Empty requests are only accepted as a wait-only queue flush.
			rr = httptest.NewRecorder()
			s.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/db/execute?queue&noleader", strings.NewReader(tc.body)))
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("without wait: status=%d, want 400; body: %s", rr.Code, rr.Body)
			}
		})
	}
}

func Test_QueuedExecuteNoLeader(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())
	resp, err := client.Post(host+"/db/execute?queue", "application/json",
		strings.NewReader(`["CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"]`))
	if err != nil {
		t.Fatalf("failed to make queued execute request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable, got %d", resp.StatusCode)
	}
}

func Test_Licenses(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	// Test GET request
	resp, err := client.Get(host + "/licenses")
	if err != nil {
		t.Fatalf("failed to make licenses request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK, got %d", resp.StatusCode)
	}

	// Check content type
	if ct := resp.Header.Get("Content-Type"); ct != "text/plain; charset=utf-8" {
		t.Fatalf("unexpected content type, exp: text/plain; charset=utf-8, got: %s", ct)
	}

	// Check response body contains license text
	body := mustReadBody(t, resp)
	if !strings.Contains(body, "MIT License") {
		t.Fatalf("response body does not contain expected license text, got: %s", body)
	}
}

func Test_LicensesMethodNotAllowed(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	// Test POST request
	resp, err := client.Post(host+"/licenses", "text/plain", nil)
	if err != nil {
		t.Fatalf("failed to make POST request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected StatusMethodNotAllowed for POST, got %d", resp.StatusCode)
	}

	// Test DELETE request
	req, err := http.NewRequest("DELETE", host+"/licenses", nil)
	if err != nil {
		t.Fatalf("failed to create DELETE request")
	}
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("failed to make DELETE request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected StatusMethodNotAllowed for DELETE, got %d", resp.StatusCode)
	}
}

func Test_LicensesAuth(t *testing.T) {
	c := &mockCredentialStore{HasPermOK: false}
	m := &MockStore{}
	n := &mockClusterService{}
	s := New("127.0.0.1:0", m, n, proxy.New(m, n), c)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	// Test unauthorized access
	resp, err := client.Get(host + "/licenses")
	if err != nil {
		t.Fatalf("failed to make request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized, got %d", resp.StatusCode)
	}
}

func Test_UIIndex(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Get(host + "/console/")
	if err != nil {
		t.Fatalf("failed to make UI request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected StatusOK for /console/, got %d", resp.StatusCode)
	}

	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html content type, got %s", ct)
	}

	body := mustReadBody(t, resp)
	if !strings.Contains(body, "rqlite") {
		t.Fatalf("response body does not contain 'rqlite'")
	}
}

func Test_UIStaticAssets(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	// Every script index.html loads must be served from the embedded assets.
	for _, asset := range []string{
		"/console/static/css/style.css",
		"/console/static/css/cluster.css",
		"/console/static/css/monitoring.css",
		"/console/static/js/api.js",
		"/console/static/js/schema.js",
		"/console/static/js/app.js",
		"/console/static/js/cluster.js",
		"/console/static/js/monitoring-export.js",
		"/console/static/js/monitoring.js",
		"/console/static/monitoring.json",
	} {
		resp, err := client.Get(host + asset)
		if err != nil {
			t.Fatalf("failed to request %s: %s", asset, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected StatusOK for %s, got %d", asset, resp.StatusCode)
		}
	}
}

func Test_UIRedirectSlash(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Get(host + "/console")
	if err != nil {
		t.Fatalf("failed to make /console request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMovedPermanently {
		t.Fatalf("expected StatusMovedPermanently for /console, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Location") != "/console/" {
		t.Fatalf("expected redirect to /console/, got %s", resp.Header.Get("Location"))
	}
}

func Test_UIMethodNotAllowed(t *testing.T) {
	m := &MockStore{}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Post(host+"/console/", "text/plain", nil)
	if err != nil {
		t.Fatalf("failed to make POST request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected StatusMethodNotAllowed for POST /console/, got %d", resp.StatusCode)
	}
}

func Test_UIAuth(t *testing.T) {
	c := &mockCredentialStore{HasPermOK: false}
	m := &MockStore{}
	n := &mockClusterService{}
	s := New("127.0.0.1:0", m, n, proxy.New(m, n), c)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	client := &http.Client{}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Get(host + "/console/")
	if err != nil {
		t.Fatalf("failed to make request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized, got %d", resp.StatusCode)
	}
}

func Test_ForwardingRedirectQuery(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
		return nil, 0, store.ErrNotLeader
	}

	c := &mockClusterService{
		apiAddr: "https://bar:5678",
	}
	c.queryFn = func(qr *command.QueryRequest, addr string, timeout time.Duration) ([]*command.QueryRows, uint64, error) {
		rows := &command.QueryRows{
			Columns: []string{},
			Types:   []string{},
		}
		return []*command.QueryRows{rows}, 0, nil
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	// Check queries.
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Get(host + "/db/query?pretty&timings&q=SELECT%20%2A%20FROM%20foo")
	if err != nil {
		t.Fatalf("failed to make query request")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for nodes, got %d", resp.StatusCode)
	}

	resp, err = client.Get(host + "/db/query?redirect&pretty&timings&q=SELECT%20%2A%20FROM%20foo")
	if err != nil {
		t.Fatalf("failed to make redirected query request: %s", err)
	}
	if resp.StatusCode != http.StatusMovedPermanently {
		t.Fatalf("failed to get expected StatusMovedPermanently for query, got %d", resp.StatusCode)
	}

	// Check leader failure case.
	m.leaderAddr = ""
	resp, err = client.Get(host + "/db/query?pretty&timings&q=SELECT%20%2A%20FROM%20foo")
	if err != nil {
		t.Fatalf("failed to make query forwarded request")
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable for node with no leader, got %d", resp.StatusCode)
	}
}

func Test_ForwardingRedirectExecute(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		return nil, 0, store.ErrNotLeader
	}

	c := &mockClusterService{
		apiAddr: "https://bar:5678",
	}
	c.executeFn = func(er *command.ExecuteRequest, addr string, timeout time.Duration) ([]*command.ExecuteQueryResponse, uint64, error) {
		result := &command.ExecuteQueryResponse{
			Result: &command.ExecuteQueryResponse_E{
				E: &command.ExecuteResult{
					LastInsertId: 1234,
					RowsAffected: 5678,
				},
			},
		}
		return []*command.ExecuteQueryResponse{result}, 0, nil
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	// Check executes.
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Post(host+"/db/execute", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make execute request")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for execute, got %d", resp.StatusCode)
	}

	resp, err = client.Post(host+"/db/execute?redirect", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make redirected execute request: %s", err)
	}
	if resp.StatusCode != http.StatusMovedPermanently {
		t.Fatalf("failed to get expected StatusMovedPermanently for execute, got %d", resp.StatusCode)
	}

	// Check leader failure case.
	m.leaderAddr = ""
	resp, err = client.Post(host+"/db/execute", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make execute request")
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable for node with no leader, got %d", resp.StatusCode)
	}
}

func Test_ForwardingRedirectExecuteQuery(t *testing.T) {
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	m.requestFn = func(er *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		return nil, 0, 0, store.ErrNotLeader
	}

	c := &mockClusterService{
		apiAddr: "https://bar:5678",
	}
	c.requestFn = func(er *command.ExecuteQueryRequest, addr string, timeout time.Duration) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		resp := &command.ExecuteQueryResponse{
			Result: &command.ExecuteQueryResponse_E{
				E: &command.ExecuteResult{
					LastInsertId: 1234,
					RowsAffected: 5678,
				},
			},
		}
		return []*command.ExecuteQueryResponse{resp}, 0, 0, nil
	}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	// Check ExecuteQuery.
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	host := fmt.Sprintf("http://%s", s.Addr().String())

	resp, err := client.Post(host+"/db/request", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make ExecuteQuery request")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to get expected StatusOK for ExecuteQuery, got %d", resp.StatusCode)
	}

	resp, err = client.Post(host+"/db/request?redirect", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make redirected ExecuteQuery request: %s", err)
	}
	if resp.StatusCode != http.StatusMovedPermanently {
		t.Fatalf("failed to get expected StatusMovedPermanently for execute, got %d", resp.StatusCode)
	}

	// Check leader failure case.
	m.leaderAddr = ""
	resp, err = client.Post(host+"/db/request", "application/json", strings.NewReader(`["Some SQL"]`))
	if err != nil {
		t.Fatalf("failed to make ExecuteQuery request")
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed to get expected StatusServiceUnavailable for node with no leader, got %d", resp.StatusCode)
	}
}

func Test_timeoutVersionPrettyQueryParam(t *testing.T) {
	defStr := "10s"
	def := mustParseDuration(defStr)
	tests := []struct {
		u        string
		dur      string
		ver      string
		pretty   bool
		parseErr bool
	}{
		{
			u:      "http://localhost:4001/nodes?pretty&timeout=5s&ver=2",
			dur:    "5s",
			pretty: true,
			ver:    "2",
		},
		{
			u:   "http://localhost:4001/nodes?timeout=2m",
			dur: "2m",
		},
		{
			u:   "http://localhost:4001/nodes?x=777&timeout=5s",
			dur: "5s",
		},
		{
			u:   "http://localhost:4001/nodes",
			dur: defStr,
		},
		{
			u:   "http://localhost:4001/nodes?ver=666",
			dur: defStr,
			ver: "666",
		},
		{
			u:      "http://localhost:4001/nodes?pretty&ver=666",
			dur:    defStr,
			pretty: true,
			ver:    "666",
		},
		{
			u:        "http://localhost:4001/nodes?timeout=zdfjkh",
			parseErr: true,
		},
		{
			u:        "http://localhost:4001/db/query?q=",
			dur:      defStr,
			parseErr: true,
		},
	}

	for i, tt := range tests {
		mustURLParse(tt.u) // Make sure it's OK.
		req, err := http.NewRequest("GET", tt.u, nil)
		if err != nil {
			t.Fatalf("failed to create request: %s", err)
		}
		qp, err := NewQueryParams(req)
		if err != nil {
			if !tt.parseErr {
				t.Fatalf(" unexpectedly failed to parse query params on test %d: %s", i, err)
			}
			continue
		}

		if got, exp := qp.Timeout(def), mustParseDuration(tt.dur); got != exp {
			t.Fatalf("got wrong timeout on test %d, expected %s, got %s", i, exp, got)
		}
		if got, exp := qp.Version(), tt.ver; got != exp {
			t.Fatalf("got wrong version on test %d, expected %s, got %s", i, exp, got)
		}
		if got, exp := qp.Pretty(), tt.pretty; got != exp {
			t.Fatalf("got wrong pretty on test %d, expected %t, got %t", i, exp, got)
		}
	}
}

func Test_Leader_GET(t *testing.T) {
	store := &MockStore{leaderAddr: "127.0.0.1:8001"}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test GET request
	req, err := http.NewRequest("GET", "/leader", nil)
	if err != nil {
		t.Fatalf("failed to create GET request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	// Ensure the response is well formed.
	var node Node
	if err := json.Unmarshal(rr.Body.Bytes(), &node); err != nil {
		t.Fatalf("failed to unmarshal response body: %s", err.Error())
	}
}

func Test_Leader_GET_NoLeader(t *testing.T) {
	store := &MockStore{}
	cluster := &mockClusterService{}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	for _, url := range []string{"/leader", "/leader?pretty"} {
		req, err := http.NewRequest("GET", url, nil)
		if err != nil {
			t.Fatalf("failed to create GET request: %s", err.Error())
		}
		rr := httptest.NewRecorder()
		s.ServeHTTP(rr, req)

		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s: expected 503, got %d", url, rr.Code)
		}
		if ct := rr.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("%s: unexpected Content-Type: %s", url, ct)
		}

		// The body must be JSON carrying the error, so clients can parse it.
		var resp Response
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: failed to unmarshal response body %q: %s", url, rr.Body.String(), err.Error())
		}
		if resp.Error != "leader not found" {
			t.Fatalf("%s: unexpected error in response: %q", url, resp.Error)
		}
	}
}

func Test_DBTimeoutQueryParam(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		want    time.Duration
		wantErr bool
	}{
		{
			name: "1s",
			url:  "http://localhost:4001/db/query?db_timeout=1s",
			want: 1 * time.Second,
		},
		{
			name: "100ms",
			url:  "http://localhost:4001/db/query?db_timeout=100ms",
			want: 100 * time.Millisecond,
		},
		{
			name: "default value",
			url:  "http://localhost:4001/db/query",
			want: 0,
		},
		{
			name:    "parse error",
			url:     "http://localhost:4001/db/query?db_timeout=xyz",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mustURLParse(tt.url)
			req, err := http.NewRequest("GET", tt.url, nil)
			if err != nil {
				t.Fatalf("failed to create request: %s", err)
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				if !tt.wantErr {
					t.Fatalf("failed to create request: %s", err)
				}
			}

			got := qp.DBTimeout(0)
			if got != tt.want {
				t.Fatalf("want %d, got %d", tt.want, got)
			}
		})
	}
}

// Test_DBTimeoutQueriesOnly tests that a database timeout set in the URL is
// passed on for queries, but is never set on an execute request.
func Test_DBTimeoutQueriesOnly(t *testing.T) {
	var executeTimeout, queryTimeout, requestTimeout int64 = -1, -1, -1
	m := &MockStore{}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		executeTimeout = er.Request.DbTimeout
		return nil, 0, nil
	}
	m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
		queryTimeout = qr.Request.DbTimeout
		return nil, 0, nil
	}
	m.requestFn = func(eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		requestTimeout = eqr.Request.DbTimeout
		return nil, 0, 0, nil
	}
	c := &mockClusterService{}

	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()

	host := fmt.Sprintf("http://%s", s.Addr().String())
	for _, path := range []string{"/db/execute", "/db/query", "/db/request"} {
		resp, err := http.Post(host+path+"?db_timeout=1s", "application/json", strings.NewReader(`["Some SQL"]`))
		if err != nil {
			t.Fatalf("failed to make request to %s: %s", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("failed to get expected StatusOK for %s, got %d", path, resp.StatusCode)
		}
	}

	if exp, got := int64(0), executeTimeout; exp != got {
		t.Fatalf("execute request has wrong timeout, exp %d, got %d", exp, got)
	}
	if exp, got := time.Second.Nanoseconds(), queryTimeout; exp != got {
		t.Fatalf("query request has wrong timeout, exp %d, got %d", exp, got)
	}
	// Whether a unified request contains a write is for the Store to decide.
	if exp, got := time.Second.Nanoseconds(), requestTimeout; exp != got {
		t.Fatalf("unified request has wrong timeout, exp %d, got %d", exp, got)
	}
}

func Test_Leader_POST(t *testing.T) {
	stepdownCalled := false
	stepdownWait := false
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			stepdownCalled = true
			stepdownWait = wait
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test POST request without wait
	req, err := http.NewRequest("POST", "/leader", nil)
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be called")
	}

	if stepdownWait {
		t.Fatalf("expected stepdown to be called with wait=false")
	}

	// Test POST request with wait
	stepdownCalled = false
	stepdownWait = false

	req, err = http.NewRequest("POST", "/leader?wait", nil)
	if err != nil {
		t.Fatalf("failed to create POST request with wait: %s", err.Error())
	}
	rr = httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be called")
	}

	if !stepdownWait {
		t.Fatalf("expected stepdown to be called with wait=true")
	}
}

func Test_Leader_POST_WithID(t *testing.T) {
	var gotID string
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			gotID = id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test POST request without wait
	req, err := http.NewRequest("POST", "/leader", strings.NewReader(`{"id": "foo"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if got, exp := gotID, "foo"; got != exp {
		t.Fatalf("wrong node ID received by handler, got %s, exp %s", got, exp)
	}
}

func Test_LeaderPOSTRejectsTrailingJSON(t *testing.T) {
	for _, body := range []string{`{"id":"node1"} {"id":"node2"}`, `{"id":"node1"} junk`, `{} null`} {
		t.Run(body, func(t *testing.T) {
			called := false
			m := &MockStore{stepdownFn: func(bool, string) error { called = true; return nil }}
			c := &mockClusterService{}
			s := New("", m, c, proxy.New(m, c), nil)
			rr := httptest.NewRecorder()
			s.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/leader", strings.NewReader(body)))
			if rr.Code != http.StatusBadRequest || called {
				t.Fatalf("status=%d, stepdown called=%v; want 400 without stepdown", rr.Code, called)
			}
		})
	}
}

func Test_LeaderPOSTAllowsTrailingWhitespace(t *testing.T) {
	called := false
	m := &MockStore{stepdownFn: func(_ bool, id string) error {
		called = true
		if id != "node1" {
			t.Fatalf("unexpected target %q", id)
		}
		return nil
	}}
	c := &mockClusterService{}
	s := New("", m, c, proxy.New(m, c), nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/leader", strings.NewReader("{\"id\":\"node1\"}\n\t ")))
	if rr.Code != http.StatusOK || !called {
		t.Fatalf("status=%d, stepdown called=%v; want 200 with stepdown", rr.Code, called)
	}
}

func Test_Leader_POST_BadID(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test POST request without wait
	req, err := http.NewRequest("POST", "/leader", strings.NewReader(`{ junk}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
}

func Test_LeaderPOST_ForwardToLeader(t *testing.T) {
	stepdownCalled := false
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		stepdownFn: func(sr *command.StepdownRequest, nodeAddr string, t time.Duration) error {
			stepdownCalled = true
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/leader", nil)
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be forwarded to leader")
	}
}

func Test_LeaderPOST_ForwardError(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		stepdownFn: func(sr *command.StepdownRequest, nodeAddr string, t time.Duration) error {
			return errors.New("stepdown failed")
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/leader", nil)
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "stepdown failed" {
		t.Fatalf("expected error 'stepdown failed', got %q", resp.Error)
	}
}

func Test_Leader_POST_NodeNotFound(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return store.ErrNodeNotFound
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/leader", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Leader_POST_NodeNotFound_Forwarded(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		stepdownFn: func(sr *command.StepdownRequest, nodeAddr string, t time.Duration) error {
			// The cluster client rebuilds the remote error from its message.
			return errors.New(store.ErrNodeNotFound.Error())
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/leader", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Remove_DELETE(t *testing.T) {
	removedID := ""
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		removeFn: func(rn *command.RemoveNodeRequest) error {
			removedID = rn.Id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("DELETE", "/remove", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create DELETE request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if removedID != "node1" {
		t.Fatalf("expected node1 to be removed, got %q", removedID)
	}
}

func Test_Remove_DELETE_StoreError(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		removeFn: func(rn *command.RemoveNodeRequest) error {
			return errors.New("remove failed")
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("DELETE", "/remove", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create DELETE request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "remove failed" {
		t.Fatalf("expected error 'remove failed', got %q", resp.Error)
	}
}

func Test_Remove_DELETE_ForwardError(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		removeFn: func(rn *command.RemoveNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		removeNodeFn: func(rn *command.RemoveNodeRequest, nodeAddr string, t time.Duration) error {
			return errors.New("remove failed")
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("DELETE", "/remove", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create DELETE request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "remove failed" {
		t.Fatalf("expected error 'remove failed', got %q", resp.Error)
	}
}

func Test_Demote_POST(t *testing.T) {
	demotedID := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			demotedID = dn.Id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if demotedID != "node1" {
		t.Fatalf("expected node1 to be demoted, got %q", demotedID)
	}
}

func Test_Demote_POST_BadRequest(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			t.Fatalf("demote should not be called")
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	for _, body := range []string{``, `not json`, `{}`, `{"foo": "bar"}`, `{"id": "node1", "foo": "bar"}`} {
		req, err := http.NewRequest("POST", "/demote", strings.NewReader(body))
		if err != nil {
			t.Fatalf("failed to create POST request: %s", err.Error())
		}
		rr := httptest.NewRecorder()
		s.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for body %q, got %d", body, rr.Code)
		}
	}
}

func Test_Demote_POST_StoreError(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return errors.New("demote failed")
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "demote failed" {
		t.Fatalf("expected error 'demote failed', got %q", resp.Error)
	}
}

func Test_Demote_POST_NodeNotFound(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return store.ErrNodeNotFound
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Demote_POST_ForwardToLeader(t *testing.T) {
	forwardedID := ""
	forwardedAddr := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		demoteNodeFn: func(dn *command.DemoteNodeRequest, nodeAddr string, t time.Duration) error {
			forwardedID = dn.Id
			forwardedAddr = nodeAddr
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if forwardedID != "node1" {
		t.Fatalf("expected demote of node1 to be forwarded to leader, got %q", forwardedID)
	}
	if forwardedAddr != "127.0.0.1:8001" {
		t.Fatalf("expected demote to be forwarded to 127.0.0.1:8001, got %q", forwardedAddr)
	}
}

func Test_Demote_POST_ForwardError(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		demoteNodeFn: func(dn *command.DemoteNodeRequest, nodeAddr string, t time.Duration) error {
			return errors.New("demote failed")
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "demote failed" {
		t.Fatalf("expected error 'demote failed', got %q", resp.Error)
	}
}

func Test_Demote_POST_NodeNotFound_Forwarded(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		demoteNodeFn: func(dn *command.DemoteNodeRequest, nodeAddr string, t time.Duration) error {
			// The cluster client rebuilds the remote error from its message.
			return errors.New(store.ErrNodeNotFound.Error())
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/demote", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Demote_POST_Redirect(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		demoteFn: func(dn *command.DemoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		demoteNodeFn: func(dn *command.DemoteNodeRequest, nodeAddr string, _ time.Duration) error {
			t.Fatalf("demote should not be forwarded when redirect is requested")
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/demote?redirect", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusMovedPermanently {
		t.Fatalf("expected 301, got %d", rr.Code)
	}
}

func Test_Promote_POST(t *testing.T) {
	promotedID := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			promotedID = pn.Id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if promotedID != "node1" {
		t.Fatalf("expected node1 to be promoted, got %q", promotedID)
	}
}

func Test_Promote_POST_BadRequest(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			t.Fatalf("promote should not be called")
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	for _, body := range []string{``, `not json`, `{}`, `{"foo": "bar"}`, `{"id": "node1", "foo": "bar"}`} {
		req, err := http.NewRequest("POST", "/promote", strings.NewReader(body))
		if err != nil {
			t.Fatalf("failed to create POST request: %s", err.Error())
		}
		rr := httptest.NewRecorder()
		s.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for body %q, got %d", body, rr.Code)
		}
	}
}

func Test_Promote_POST_StoreError(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			return errors.New("promote failed")
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "promote failed" {
		t.Fatalf("expected error 'promote failed', got %q", resp.Error)
	}
}

func Test_Promote_POST_NodeNotFound(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(dn *command.PromoteNodeRequest) error {
			return store.ErrNodeNotFound
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Promote_POST_ForwardToLeader(t *testing.T) {
	forwardedID := ""
	forwardedAddr := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		promoteNodeFn: func(pn *command.PromoteNodeRequest, nodeAddr string, t time.Duration) error {
			forwardedID = pn.Id
			forwardedAddr = nodeAddr
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if forwardedID != "node1" {
		t.Fatalf("expected promote of node1 to be forwarded to leader, got %q", forwardedID)
	}
	if forwardedAddr != "127.0.0.1:8001" {
		t.Fatalf("expected promote to be forwarded to 127.0.0.1:8001, got %q", forwardedAddr)
	}
}

func Test_Promote_POST_ForwardError(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		promoteNodeFn: func(pn *command.PromoteNodeRequest, nodeAddr string, t time.Duration) error {
			return errors.New("promote failed")
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != "promote failed" {
		t.Fatalf("expected error 'promote failed', got %q", resp.Error)
	}
}

func Test_Promote_POST_NodeNotFound_Forwarded(t *testing.T) {
	st := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(dn *command.PromoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		promoteNodeFn: func(dn *command.PromoteNodeRequest, nodeAddr string, t time.Duration) error {
			// The cluster client rebuilds the remote error from its message.
			return errors.New(store.ErrNodeNotFound.Error())
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", st, cluster, proxy.New(st, cluster), cred)

	req, err := http.NewRequest("POST", "/promote", strings.NewReader(`{"id": "nonexistent"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON error body, got %q: %s", rr.Body.String(), err)
	}
	if resp.Error != store.ErrNodeNotFound.Error() {
		t.Fatalf("expected error %q, got %q", store.ErrNodeNotFound.Error(), resp.Error)
	}
}

func Test_Promote_POST_Redirect(t *testing.T) {
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		promoteFn: func(pn *command.PromoteNodeRequest) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		promoteNodeFn: func(pn *command.PromoteNodeRequest, nodeAddr string, _ time.Duration) error {
			t.Fatalf("promote should not be forwarded when redirect is requested")
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("POST", "/promote?redirect", strings.NewReader(`{"id": "node1"}`))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusMovedPermanently {
		t.Fatalf("expected 301, got %d", rr.Code)
	}
}

func Test_LeaderMethodNotAllowed(t *testing.T) {
	store := &MockStore{leaderAddr: "127.0.0.1:8001"}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	req, err := http.NewRequest("DELETE", "/leader", nil)
	if err != nil {
		t.Fatalf("failed to create DELETE request: %s", err.Error())
	}
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func Test_Leader_POST_JSON_TargetNode(t *testing.T) {
	stepdownCalled := false
	stepdownWait := false
	stepdownID := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			stepdownCalled = true
			stepdownWait = wait
			stepdownID = id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test with JSON body specifying target node
	reqBody := `{"id": "node1"}`
	req, err := http.NewRequest("POST", "/leader?wait", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be called")
	}

	if !stepdownWait {
		t.Fatalf("expected stepdown to be called with wait=true")
	}

	if stepdownID != "node1" {
		t.Fatalf("expected stepdown to be called with id='node1', got '%s'", stepdownID)
	}
}

func Test_Leader_POST_JSON_EmptyID(t *testing.T) {
	stepdownCalled := false
	stepdownID := ""
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			stepdownCalled = true
			stepdownID = id
			return nil
		},
	}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test with JSON body but empty ID (should behave like no JSON)
	reqBody := `{"id": ""}`
	req, err := http.NewRequest("POST", "/leader", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be called")
	}

	if stepdownID != "" {
		t.Fatalf("expected stepdown to be called with empty id, got '%s'", stepdownID)
	}
}

func Test_Leader_POST_JSON_InvalidJSON(t *testing.T) {
	store := &MockStore{leaderAddr: "127.0.0.1:8001"}
	cluster := &mockClusterService{apiAddr: "http://127.0.0.1:4001"}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test with invalid JSON
	reqBody := `{"id": "node1"`
	req, err := http.NewRequest("POST", "/leader", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}

	if !strings.Contains(rr.Body.String(), "invalid JSON") {
		t.Fatalf("expected error message to contain 'invalid JSON', got %s", rr.Body.String())
	}
}

func Test_Leader_POST_JSON_ForwardToLeader(t *testing.T) {
	stepdownCalled := false
	var forwardedRequest *command.StepdownRequest
	store := &MockStore{
		leaderAddr: "127.0.0.1:8001",
		stepdownFn: func(wait bool, id string) error {
			return store.ErrNotLeader
		},
	}
	cluster := &mockClusterService{
		apiAddr: "http://127.0.0.1:4001",
		stepdownFn: func(sr *command.StepdownRequest, nodeAddr string, t time.Duration) error {
			stepdownCalled = true
			forwardedRequest = sr
			return nil
		},
	}
	cred := &mockCredentialStore{HasPermOK: true}

	s := New("127.0.0.1:4001", store, cluster, proxy.New(store, cluster), cred)

	// Test forwarding with target node ID
	reqBody := `{"id": "node1"}`
	req, err := http.NewRequest("POST", "/leader?wait", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("failed to create POST request: %s", err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	if !stepdownCalled {
		t.Fatalf("expected stepdown to be forwarded to leader")
	}

	if forwardedRequest == nil {
		t.Fatalf("expected stepdown request to be forwarded")
	}

	if forwardedRequest.Id != "node1" {
		t.Fatalf("expected forwarded request to have id='node1', got '%s'", forwardedRequest.Id)
	}

	if !forwardedRequest.Wait {
		t.Fatalf("expected forwarded request to have wait=true")
	}
}

func Test_SQLAnalyze_InvalidJSON(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`not json`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for invalid JSON, got %d", resp.StatusCode)
	}
}

func Test_SQLAnalyze_Random(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(RANDOM())"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected StatusOK, got %d", resp.StatusCode)
	}

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	if r["original"] != "INSERT INTO foo VALUES(RANDOM())" {
		t.Fatalf("unexpected original: %v", r["original"])
	}

	// RANDOM() should be replaced with an integer (positive or negative)
	rewritten := r["rewritten"].(string)
	if !regexp.MustCompile(`VALUES \(-?\d+\)`).MatchString(rewritten) {
		t.Fatalf("expected RANDOM() to be replaced with integer, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_RandomBlob(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(RANDOMBLOB(16))"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	if r["original"] != "INSERT INTO foo VALUES(RANDOMBLOB(16))" {
		t.Fatalf("unexpected original: %v", r["original"])
	}

	// RANDOMBLOB(16) should be replaced with x'...' containing 32 hex chars (16 bytes)
	rewritten := r["rewritten"].(string)
	if !regexp.MustCompile(`VALUES \(x'[A-F0-9]{32}'\)`).MatchString(rewritten) {
		t.Fatalf("expected RANDOMBLOB(16) to be replaced with 32-char hex blob, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_TimeFunctions(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	// Julian day pattern: a decimal number like 2461077.397825
	julianDayPattern := `\d{7}\.\d+`

	testCases := []struct {
		name     string
		input    string
		funcName string
	}{
		{"datetime", `["INSERT INTO foo VALUES(datetime('now'))"]`, "datetime"},
		{"date", `["INSERT INTO foo VALUES(date('now'))"]`, "date"},
		{"time", `["INSERT INTO foo VALUES(time('now'))"]`, "time"},
		{"julianday", `["INSERT INTO foo VALUES(julianday('now'))"]`, "julianday"},
		{"unixepoch", `["INSERT INTO foo VALUES(unixepoch('now'))"]`, "unixepoch"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.Post(host+"/db/sql", "application/json",
				strings.NewReader(tc.input))
			if err != nil {
				t.Fatalf("failed to make request: %s", err)
			}
			defer resp.Body.Close()

			r := mustGetFirstResult(t, mustReadBody(t, resp))

			// Check that 'now' was replaced with a Julian day number
			rewritten := r["rewritten"].(string)
			funcPattern := regexp.MustCompile(tc.funcName + `\(` + julianDayPattern + `\)`)
			if !funcPattern.MatchString(rewritten) {
				t.Fatalf("expected %s('now') to be replaced with Julian day, got: %s", tc.funcName, rewritten)
			}
		})
	}
}

func Test_SQLAnalyze_Strftime(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(strftime('%Y-%m-%d', 'now'))"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	// strftime('%Y-%m-%d', 'now') -> strftime('%Y-%m-%d', JULIAN_DAY)
	rewritten := r["rewritten"].(string)
	if !regexp.MustCompile(`strftime\('%Y-%m-%d', \d{7}\.\d+\)`).MatchString(rewritten) {
		t.Fatalf("expected strftime 'now' to be replaced with Julian day, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_Timediff(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(timediff('now', '2020-01-01'))"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	// timediff('now', '2020-01-01') -> timediff(JULIAN_DAY, '2020-01-01')
	rewritten := r["rewritten"].(string)
	if !regexp.MustCompile(`timediff\(\d{7}\.\d+, '2020-01-01'\)`).MatchString(rewritten) {
		t.Fatalf("expected timediff 'now' to be replaced with Julian day, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_OrderByRandom(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	// ORDER BY RANDOM() should NOT be rewritten (per documentation)
	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["SELECT * FROM foo ORDER BY RANDOM()"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	// RANDOM() should still be present in the output
	rewritten := r["rewritten"].(string)
	if !strings.Contains(rewritten, "RANDOM()") {
		t.Fatalf("expected RANDOM() to remain in ORDER BY clause, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_NoRewriteRandom(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql?norwrandom", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(RANDOM())"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	rewritten := r["rewritten"].(string)
	if !strings.Contains(rewritten, "RANDOM()") {
		t.Fatalf("expected RANDOM() to remain when norwrandom set, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_NoRewriteTime(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql?norwtime", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(datetime('now'))"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	rewritten := r["rewritten"].(string)
	if !strings.Contains(rewritten, "'now'") {
		t.Fatalf("expected 'now' to remain when norwtime set, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_ParseError(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["SLECT * FORM foo"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected StatusOK even for parse errors, got %d", resp.StatusCode)
	}

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	if r["error"] == nil || r["error"] == "" {
		t.Fatalf("expected error field to be set for invalid SQL")
	}
	if r["original"] != "SLECT * FORM foo" {
		t.Fatalf("expected original to be preserved even on error")
	}
}

func Test_SQLAnalyze_MethodNotAllowed(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	req, err := http.NewRequest("DELETE", host+"/db/sql", nil)
	if err != nil {
		t.Fatalf("failed to create request: %s", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected StatusMethodNotAllowed, got %d", resp.StatusCode)
	}
}

func Test_SQLAnalyze_GET(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Get(host + "/db/sql?q=" + url.QueryEscape("INSERT INTO foo VALUES(RANDOM())"))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected StatusOK, got %d", resp.StatusCode)
	}

	r := mustGetFirstResult(t, mustReadBody(t, resp))

	if r["original"] != "INSERT INTO foo VALUES(RANDOM())" {
		t.Fatalf("unexpected original: %v", r["original"])
	}

	rewritten := r["rewritten"].(string)
	if !regexp.MustCompile(`VALUES \(-?\d+\)`).MatchString(rewritten) {
		t.Fatalf("expected RANDOM() to be replaced with integer, got: %s", rewritten)
	}
}

func Test_SQLAnalyze_GET_NoQuery(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Get(host + "/db/sql")
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for missing query, got %d", resp.StatusCode)
	}
}

func Test_SQLAnalyze_MultipleStatements(t *testing.T) {
	host := newSQLAnalyzeHost(t)
	client := &http.Client{}

	resp, err := client.Post(host+"/db/sql", "application/json",
		strings.NewReader(`["INSERT INTO foo VALUES(RANDOM())", "INSERT INTO bar VALUES(datetime('now'))", "INSERT INTO foo VALUES(RANDOM()); INSERT INTO bar VALUES(1)"]`))
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	defer resp.Body.Close()

	body := mustReadBody(t, resp)
	var result map[string]any
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		t.Fatalf("failed to unmarshal: %s", err)
	}

	results := result["results"].([]any)
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}

	// Every statement in a single string should be present in the output.
	rewritten := results[2].(map[string]any)["rewritten"].(string)
	if !regexp.MustCompile(`^INSERT INTO "foo" VALUES \(-?\d+\); INSERT INTO "bar" VALUES \(1\)$`).MatchString(rewritten) {
		t.Fatalf("expected both statements in the string to be present, got: %s", rewritten)
	}
}

type MockStore struct {
	executeFn   func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error)
	queryFn     func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error)
	requestFn   func(eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error)
	backupFn    func(br *command.BackupRequest, dst io.Writer) (int, error)
	loadFn      func(lr *command.LoadRequest) error
	optimizeFn  func(limit int64) (int, error)
	snapshotFn  func(n uint64) error
	reapFn      func() (int, int, error)
	readFromFn  func(r io.Reader) (int64, error)
	committedFn func(timeout time.Duration) (uint64, error)
	stepdownFn  func(wait bool, id string) error
	removeFn    func(rn *command.RemoveNodeRequest) error
	demoteFn    func(dn *command.DemoteNodeRequest) error
	promoteFn   func(pn *command.PromoteNodeRequest) error
	leaderAddr  string
	notReady    bool // Inverted so Ready() defaults to true, easier to test.
}

func (m *MockStore) Execute(ctx context.Context, er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
	if m.executeFn != nil {
		return m.executeFn(er)
	}
	return nil, 0, nil
}

func (m *MockStore) Query(ctx context.Context, qr *command.QueryRequest) ([]*command.QueryRows, command.ConsistencyLevel, uint64, error) {
	if m.queryFn != nil {
		rows, idx, err := m.queryFn(qr)
		return rows, command.ConsistencyLevel_NONE, idx, err
	}
	return nil, command.ConsistencyLevel_NONE, 0, nil
}

func (m *MockStore) Request(ctx context.Context, eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
	if m.requestFn != nil {
		return m.requestFn(eqr)
	}
	return nil, 0, 0, nil
}

func (m *MockStore) Join(jr *command.JoinRequest) error {
	return nil
}

func (m *MockStore) Notify(nr *command.NotifyRequest) error {
	return nil
}

func (m *MockStore) Remove(ctx context.Context, rn *command.RemoveNodeRequest) error {
	if m.removeFn != nil {
		return m.removeFn(rn)
	}
	return nil
}

func (m *MockStore) Demote(ctx context.Context, dn *command.DemoteNodeRequest) error {
	if m.demoteFn != nil {
		return m.demoteFn(dn)
	}
	return nil
}

func (m *MockStore) Promote(ctx context.Context, pn *command.PromoteNodeRequest) error {
	if m.promoteFn != nil {
		return m.promoteFn(pn)
	}
	return nil
}

func (m *MockStore) Leader() (*store.Server, error) {
	if m.leaderAddr == "" {
		return nil, store.ErrLeaderNotFound
	}
	return &store.Server{
		Addr: m.leaderAddr,
	}, nil
}

func (m *MockStore) Ready() bool {
	return !m.notReady
}

func (m *MockStore) Committed(timeout time.Duration) (uint64, error) {
	if m.committedFn != nil {
		return m.committedFn(timeout)
	}
	return 0, nil
}

func (m *MockStore) Stats() (map[string]any, error) {
	return nil, nil
}

func (m *MockStore) Nodes() ([]*store.Server, error) {
	return nil, nil
}

func (m *MockStore) Backup(ctx context.Context, br *command.BackupRequest, w io.Writer) (int, error) {
	if m.backupFn == nil {
		return 0, nil
	}
	return m.backupFn(br, w)
}

func (m *MockStore) Load(ctx context.Context, lr *command.LoadRequest) error {
	if m.loadFn != nil {
		return m.loadFn(lr)
	}
	return nil
}

func (m *MockStore) Optimize(limit int64) (int, error) {
	if m.optimizeFn != nil {
		return m.optimizeFn(limit)
	}
	return 0, nil
}

func (m *MockStore) Snapshot(n uint64) error {
	if m.snapshotFn != nil {
		return m.snapshotFn(n)
	}
	return nil
}

func (m *MockStore) Reap() (int, int, error) {
	if m.reapFn != nil {
		return m.reapFn()
	}
	return 0, 0, nil
}

func (m *MockStore) ReadFrom(r io.Reader) (int64, error) {
	if m.readFromFn != nil {
		return m.readFromFn(r)
	}
	return 0, nil
}

func (m *MockStore) Stepdown(wait bool, id string) error {
	if m.stepdownFn != nil {
		return m.stepdownFn(wait, id)
	}
	return nil
}

func (m *MockStore) LeaderAddr() (string, error) {
	return m.leaderAddr, nil
}

type mockClusterService struct {
	apiAddr       string
	executeFn     func(er *command.ExecuteRequest, addr string, t time.Duration) ([]*command.ExecuteQueryResponse, uint64, error)
	queryFn       func(qr *command.QueryRequest, addr string, t time.Duration) ([]*command.QueryRows, uint64, error)
	requestFn     func(eqr *command.ExecuteQueryRequest, nodeAddr string, timeout time.Duration) ([]*command.ExecuteQueryResponse, uint64, uint64, error)
	backupFn      func(br *command.BackupRequest, addr string, t time.Duration, w io.Writer) (int, error)
	loadFn        func(lr *command.LoadRequest, addr string, t time.Duration) error
	removeNodeFn  func(rn *command.RemoveNodeRequest, nodeAddr string, t time.Duration) error
	demoteNodeFn  func(dn *command.DemoteNodeRequest, nodeAddr string, t time.Duration) error
	promoteNodeFn func(pn *command.PromoteNodeRequest, nodeAddr string, t time.Duration) error
	stepdownFn    func(sr *command.StepdownRequest, nodeAddr string, t time.Duration) error
}

func (m *mockClusterService) GetNodeMeta(ctx context.Context, a string, r int, t time.Duration) (*cluster.NodeMeta, error) {
	return &cluster.NodeMeta{
		Url: m.apiAddr,
	}, nil
}

func (m *mockClusterService) Execute(ctx context.Context, er *command.ExecuteRequest, addr string, creds *cluster.Credentials, t time.Duration, r int) ([]*command.ExecuteQueryResponse, uint64, error) {
	if m.executeFn != nil {
		return m.executeFn(er, addr, t)
	}
	return nil, 0, nil
}

func (m *mockClusterService) Query(ctx context.Context, qr *command.QueryRequest, addr string, creds *cluster.Credentials, t time.Duration, r int) ([]*command.QueryRows, uint64, error) {
	if m.queryFn != nil {
		return m.queryFn(qr, addr, t)
	}
	return nil, 0, nil
}

func (m *mockClusterService) Request(ctx context.Context, eqr *command.ExecuteQueryRequest, nodeAddr string, creds *cluster.Credentials, timeout time.Duration, r int) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
	if m.requestFn != nil {
		return m.requestFn(eqr, nodeAddr, timeout)
	}
	return nil, 0, 0, nil
}

func (m *mockClusterService) Backup(ctx context.Context, br *command.BackupRequest, addr string, creds *cluster.Credentials, t time.Duration, w io.Writer) (int, error) {
	if m.backupFn != nil {
		return m.backupFn(br, addr, t, w)
	}
	return 0, nil
}

func (m *mockClusterService) Load(ctx context.Context, lr *command.LoadRequest, nodeAddr string, creds *cluster.Credentials, timeout time.Duration, r int) error {
	if m.loadFn != nil {
		return m.loadFn(lr, nodeAddr, timeout)
	}
	return nil
}

func (m *mockClusterService) RemoveNode(ctx context.Context, rn *command.RemoveNodeRequest, addr string, creds *cluster.Credentials, t time.Duration) error {
	if m.removeNodeFn != nil {
		return m.removeNodeFn(rn, addr, t)
	}
	return nil
}

func (m *mockClusterService) DemoteNode(ctx context.Context, dn *command.DemoteNodeRequest, addr string, creds *cluster.Credentials, t time.Duration) error {
	if m.demoteNodeFn != nil {
		return m.demoteNodeFn(dn, addr, t)
	}
	return nil
}

func (m *mockClusterService) PromoteNode(ctx context.Context, pn *command.PromoteNodeRequest, addr string, creds *cluster.Credentials, t time.Duration) error {
	if m.promoteNodeFn != nil {
		return m.promoteNodeFn(pn, addr, t)
	}
	return nil
}

func (m *mockClusterService) Stepdown(ctx context.Context, sr *command.StepdownRequest, addr string, creds *cluster.Credentials, t time.Duration) error {
	if m.stepdownFn != nil {
		return m.stepdownFn(sr, addr, t)
	}
	return nil
}

type mockCredentialStore struct {
	HasPermOK bool
	aaFunc    func(username, password, perm string) bool
}

func (m *mockCredentialStore) AA(username, password, perm string) bool {
	if m == nil {
		return true
	}

	if m.aaFunc != nil {
		return m.aaFunc(username, password, perm)
	}
	return m.HasPermOK
}

func (m *mockClusterService) Stats() (map[string]any, error) {
	return nil, nil
}

type mockStatusReporter struct {
}

func (m *mockStatusReporter) Stats() (map[string]any, error) {
	return nil, nil
}

func mustNewHTTPRequest(url string) *http.Request {
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		panic("failed to create HTTP request for testing")
	}
	return req
}

func mustURLParse(s string) *url.URL {
	u, err := url.Parse(s)
	if err != nil {
		panic("failed to URL parse string")
	}
	return u
}

func mustParseDuration(d string) time.Duration {
	if dur, err := time.ParseDuration(d); err != nil {
		panic(fmt.Sprintf("failed to parse duration %s: %s", d, err))
	} else {
		return dur
	}
}

// mustGetFirstResult is a helper to extract the first result from a JSON response.
func mustGetFirstResult(t *testing.T, body string) map[string]any {
	t.Helper()
	var result map[string]any
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		t.Fatalf("failed to unmarshal response: %s", err)
	}
	results, ok := result["results"].([]any)
	if !ok || len(results) < 1 {
		t.Fatalf("expected at least 1 result, got %v", result)
	}
	return results[0].(map[string]any)
}

func mustGetQueryParams(req *http.Request) QueryParams {
	qp, err := NewQueryParams(req)
	if err != nil {
		panic("failed to get query params")
	}
	return qp
}

func mustReadBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read response body: %s", err)
	}
	return string(b)
}

// newSQLAnalyzeHost creates a test HTTP service and returns the host URL.
// The service is automatically cleaned up when the test finishes.
func newSQLAnalyzeHost(t *testing.T) string {
	t.Helper()
	m := &MockStore{
		leaderAddr: "foo:1234",
	}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return fmt.Sprintf("http://%s", s.Addr().String())
}

// Test_ErrorsParam tests that the "errors" query parameter selects which
// error fields are rendered, on every endpoint which returns statement results.
func Test_ErrorsParam(t *testing.T) {
	errV2 := &command.Error{
		Message: "no such table: foo",
		Sqlite:  &command.SQLiteErrorCodes{Code: 1, ExtendedCode: 1},
	}
	execResp := []*command.ExecuteQueryResponse{{
		Result: &command.ExecuteQueryResponse_E{
			E: &command.ExecuteResult{Error: "no such table: foo", ErrorV2: errV2},
		},
	}}
	queryRows := []*command.QueryRows{{Error: "no such table: foo", ErrorV2: errV2}}

	m := &MockStore{leaderAddr: "foo:1234"}
	m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		return execResp, 0, nil
	}
	m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
		return queryRows, 0, nil
	}
	m.requestFn = func(eqr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
		return execResp, 0, 0, nil
	}
	c := &mockClusterService{}
	s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
	if err := s.Start(); err != nil {
		t.Fatalf("failed to start service")
	}
	defer s.Close()
	host := fmt.Sprintf("http://%s", s.Addr().String())

	const (
		v1   = `"error":"no such table: foo"`
		v2   = `"error_v2":{"message":"no such table: foo","sqlite":{"code":1,"extended_code":1}}`
		both = v1 + "," + v2
	)
	tests := []struct {
		query    string
		expected string
	}{
		{"", `{"results":[{` + both + `}]}`},
		{"?errors=both", `{"results":[{` + both + `}]}`},
		{"?errors=v3", `{"results":[{` + both + `}]}`},
		{"?errors=v1", `{"results":[{` + v1 + `}]}`},
		{"?errors=v2", `{"results":[{` + v2 + `}]}`},
		{"?errors=v1&associative", `{"results":[{` + v1 + `}]}`},
		{"?errors=v2&associative", `{"results":[{` + v2 + `}]}`},
	}

	do := func(path, query string, post bool) string {
		t.Helper()
		var resp *http.Response
		var err error
		if post {
			resp, err = http.Post(host+path+query, "application/json", strings.NewReader(`["SELECT * FROM foo"]`))
		} else {
			resp, err = http.Get(host + path + query)
		}
		if err != nil {
			t.Fatalf("%s%s: request failed: %s", path, query, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s%s: expected StatusOK, got %d", path, query, resp.StatusCode)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("%s%s: failed to read body: %s", path, query, err)
		}
		return strings.TrimSpace(string(body))
	}

	for _, tt := range tests {
		for _, ep := range []struct {
			path string
			post bool
		}{
			{"/db/execute", true},
			{"/db/query", true},
			{"/db/request", true},
		} {
			got := do(ep.path, tt.query, ep.post)
			exp := tt.expected
			if ep.path == "/db/query" && strings.Contains(tt.query, "associative") {
				// Associative query rows always carry a rows field.
				exp = strings.Replace(exp, `{"results":[{`, `{"results":[{"rows":[],`, 1)
			}
			if got != exp {
				t.Fatalf("%s%s: unexpected response\n exp: %s\n got: %s", ep.path, tt.query, exp, got)
			}
		}
	}

	// GET on /db/query must behave the same as POST.
	q := "?q=" + url.QueryEscape("SELECT * FROM foo")
	if got, exp := do("/db/query", q+"&errors=v2", false), `{"results":[{`+v2+`}]}`; got != exp {
		t.Fatalf("GET /db/query errors=v2: exp %s, got %s", exp, got)
	}
	if got, exp := do("/db/query", q+"&errors=v1", false), `{"results":[{`+v1+`}]}`; got != exp {
		t.Fatalf("GET /db/query errors=v1: exp %s, got %s", exp, got)
	}
}

func fetchSamples(t *testing.T, s *Service, query string) []metrics.Sample {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics/samples"+query, nil))
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s: got %d, headers %v", query, w.Code, w.Header())
	}
	if query == "?pretty" && !strings.Contains(w.Body.String(), "\n    ") {
		t.Fatal("expected indented samples")
	}
	var resp struct {
		ID         string           `json:"id"`
		Start      time.Time        `json:"start_time"`
		Time       time.Time        `json:"time"`
		Interval   string           `json:"collection_interval"`
		CDCEnabled bool             `json:"cdc_enabled"`
		Values     []metrics.Sample `json:"values"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Start.Equal(s.start) || resp.ID != s.MetricsSampler.NodeID() || resp.Interval != s.MetricsSampler.Interval().String() ||
		resp.CDCEnabled != s.CDCEnabled || !resp.Time.Equal(time.Now()) || resp.Values == nil {
		t.Fatalf("unexpected samples response: %s", w.Body)
	}
	return resp.Values
}
