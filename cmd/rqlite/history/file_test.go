package history

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
	"strings"
	"testing"
)

func Test_Delete(t *testing.T) {
	setTestHome(t)
	w := Writer()
	if w == nil {
		t.Fatal("failed to create history writer")
	}

	p, err := Path()
	if err != nil {
		t.Fatalf("failed to get history file path: %s", err.Error())
	}

	if !exists(p) {
		t.Fatal("history file does not exist")
	}

	w.Close()
	if err := Delete(); err != nil {
		t.Fatalf("failed to delete history file: %s", err.Error())
	}
	if exists(p) {
		t.Fatal("history file exists after deletion")
	}
}

func exists(path string) bool {
	if _, err := os.Stat(path); err != nil {
		return !errors.Is(err, fs.ErrNotExist)
	}
	return true
}

// Keep history tests away from the user's actual command history.
func setTestHome(t *testing.T) {
	t.Helper()
	key := "HOME"
	if runtime.GOOS == "windows" {
		key = "USERPROFILE"
	}
	t.Setenv(key, t.TempDir())
}

func Test_WriterReplacesExistingHistory(t *testing.T) {
	for _, replacement := range []string{"SELECT 1;\n", ""} {
		t.Run(replacement, func(t *testing.T) {
			setTestHome(t)
			path, err := Path()
			if err != nil {
				t.Fatal(err)
			}
			old := "SELECT a_long_column FROM old_table;\nSELECT stale_command;\n"
			if err := os.WriteFile(path, []byte(old), 0600); err != nil {
				t.Fatal(err)
			}
			w := Writer()
			if w == nil {
				t.Fatal("failed to open history writer")
			}
			if _, err := io.WriteString(w, replacement); err != nil {
				w.Close()
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != replacement {
				t.Fatalf("replacement history = %q, want %q", got, replacement)
			}
			r := Reader()
			if r == nil {
				t.Fatal("failed to reopen history")
			}
			defer r.Close()
			commands, err := Read(r)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Join(commands, "\n") != strings.TrimSuffix(replacement, "\n") {
				t.Fatalf("reloaded stale history: %q", commands)
			}
		})
	}
}
