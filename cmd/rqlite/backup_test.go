package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mkideal/cli"
	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

func TestBackupFileHandling(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				w.Write([]byte("new backup"))
			}))
			defer server.Close()
			client := httpcl.NewClient(server.Client(), []string{strings.TrimPrefix(server.URL, "http://")})
			ctx := &cli.Context{}
			for name, run := range map[string]func(string) error{
				"backup": func(path string) error { return backup(ctx, client, path) },
				"dump":   func(path string) error { return dump(ctx, client, path, nil) },
			} {
				t.Run(name, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "backup")
					const contents = "previous longer backup"
					if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
						t.Fatal(err)
					}
					err := run(path)
					if (err == nil) != (status == http.StatusOK) {
						t.Fatalf("unexpected request result for HTTP %d: %v", status, err)
					}
					want := contents
					if status == http.StatusOK {
						want = "new backup"
					}
					got, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					if string(got) != want {
						t.Fatalf("unexpected backup: got %q, want %q", got, want)
					}
				})
			}
		})
	}
}
