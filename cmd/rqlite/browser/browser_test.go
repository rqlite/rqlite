package browser

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

const testURL = "http://localhost:4001/console/"

func Test_Command(t *testing.T) {
	for _, tt := range []struct {
		name     string
		goos     string
		env      map[string]string
		wantName string
		wantArgs []string
	}{
		{
			name:     "darwin",
			goos:     "darwin",
			wantName: "open",
			wantArgs: []string{testURL},
		},
		{
			name:     "darwin ignores BROWSER",
			goos:     "darwin",
			env:      map[string]string{"BROWSER": "firefox"},
			wantName: "open",
			wantArgs: []string{testURL},
		},
		{
			name:     "windows",
			goos:     "windows",
			wantName: "rundll32",
			wantArgs: []string{"url.dll,FileProtocolHandler", testURL},
		},
		{
			name:     "windows ignores BROWSER",
			goos:     "windows",
			env:      map[string]string{"BROWSER": "firefox"},
			wantName: "rundll32",
			wantArgs: []string{"url.dll,FileProtocolHandler", testURL},
		},
		{
			name:     "linux with DISPLAY",
			goos:     "linux",
			env:      map[string]string{"DISPLAY": ":0"},
			wantName: "xdg-open",
			wantArgs: []string{testURL},
		},
		{
			name:     "linux with WAYLAND_DISPLAY",
			goos:     "linux",
			env:      map[string]string{"WAYLAND_DISPLAY": "wayland-0"},
			wantName: "xdg-open",
			wantArgs: []string{testURL},
		},
		{
			name:     "freebsd with DISPLAY",
			goos:     "freebsd",
			env:      map[string]string{"DISPLAY": ":0"},
			wantName: "xdg-open",
			wantArgs: []string{testURL},
		},
		{
			name:     "BROWSER without arguments",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "firefox"},
			wantName: "firefox",
			wantArgs: []string{testURL},
		},
		{
			name:     "BROWSER is used in preference to xdg-open",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "firefox", "DISPLAY": ":0"},
			wantName: "firefox",
			wantArgs: []string{testURL},
		},
		{
			name:     "BROWSER with arguments and no %s",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "firefox --new-window"},
			wantName: "firefox",
			wantArgs: []string{"--new-window", testURL},
		},
		{
			name:     "BROWSER with %s as an argument",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "firefox --new-tab %s --private-window"},
			wantName: "firefox",
			wantArgs: []string{"--new-tab", testURL, "--private-window"},
		},
		{
			name:     "BROWSER with %s inside an argument",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "chromium --app=%s"},
			wantName: "chromium",
			wantArgs: []string{"--app=" + testURL},
		},
		{
			name:     "BROWSER with several entries",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "firefox --new-tab %s:chromium %s:w3m"},
			wantName: "firefox",
			wantArgs: []string{"--new-tab", testURL},
		},
		{
			name:     "empty BROWSER",
			goos:     "linux",
			env:      map[string]string{"BROWSER": "", "DISPLAY": ":0"},
			wantName: "xdg-open",
			wantArgs: []string{testURL},
		},
		{
			name:     "BROWSER with a blank first entry",
			goos:     "linux",
			env:      map[string]string{"BROWSER": " :firefox", "DISPLAY": ":0"},
<<<<<<< HEAD
			wantName: "firefox",
			wantArgs: []string{testURL},
		},
		{
			name:     "BROWSER with only blank entries",
			goos:     "linux",
			env:      map[string]string{"BROWSER": " : :", "DISPLAY": ":0"},
=======
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
			wantName: "xdg-open",
			wantArgs: []string{testURL},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			getenv := func(key string) string { return tt.env[key] }
			name, args, err := Command(tt.goos, getenv, testURL)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if name != tt.wantName {
				t.Fatalf("unexpected name, got %q, want %q", name, tt.wantName)
			}
			if !reflect.DeepEqual(args, tt.wantArgs) {
				t.Fatalf("unexpected arguments, got %q, want %q", args, tt.wantArgs)
			}
		})
	}
}

func Test_Command_NoDisplay(t *testing.T) {
	for _, goos := range []string{"linux", "freebsd"} {
		t.Run(goos, func(t *testing.T) {
			getenv := func(string) string { return "" }
			_, _, err := Command(goos, getenv, testURL)
			if !errors.Is(err, ErrNoDisplay) {
				t.Fatalf("unexpected error, got %v, want %v", err, ErrNoDisplay)
			}
		})
	}
}

<<<<<<< HEAD
=======
// startRecorder is a stand-in for the function which starts a program. It
// records what it was asked to start, and returns err.
type startRecorder struct {
	err   error
	calls [][]string
}

func (s *startRecorder) start(name string, args ...string) error {
	s.calls = append(s.calls, append([]string{name}, args...))
	return s.err
}

>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
func Test_BrowserOpen(t *testing.T) {
	rec := &startRecorder{}
	b := &Browser{
		GOOS:   "linux",
		Getenv: func(key string) string { return map[string]string{"BROWSER": "firefox --new-tab"}[key] },
		Start:  rec.start,
	}
	if err := b.Open(testURL); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := [][]string{{"firefox", "--new-tab", testURL}}
	if !reflect.DeepEqual(rec.calls, want) {
		t.Fatalf("unexpected programs started, got %q, want %q", rec.calls, want)
	}
}

<<<<<<< HEAD
func Test_BrowserOpen_Fallback(t *testing.T) {
	rec := &startRecorder{errs: map[string]error{"firefox": os.ErrNotExist}}
	env := map[string]string{"BROWSER": "firefox --new-tab: :chromium --app=%s:w3m"}
	b := &Browser{
		GOOS:   "linux",
		Getenv: func(key string) string { return env[key] },
		Start:  rec.start,
	}
	if err := b.Open(testURL); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := [][]string{{"firefox", "--new-tab", testURL}, {"chromium", "--app=" + testURL}}
	if !reflect.DeepEqual(rec.calls, want) {
		t.Fatalf("unexpected programs started, got %q, want %q", rec.calls, want)
	}
}

func Test_BrowserOpen_AllFail(t *testing.T) {
	rec := &startRecorder{errs: map[string]error{"firefox": os.ErrNotExist, "chromium": os.ErrPermission}}
	env := map[string]string{"BROWSER": "firefox:chromium", "DISPLAY": ":0"}
	b := &Browser{
		GOOS:   "linux",
		Getenv: func(key string) string { return env[key] },
		Start:  rec.start,
	}
	err := b.Open(testURL)
	if !errors.Is(err, os.ErrNotExist) || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected both start errors, got %v", err)
	}
}

func Test_BrowserOpen_StartFails(t *testing.T) {
	errStart := errors.New("permission denied")
	rec := &startRecorder{errs: map[string]error{"open": errStart}}
=======
func Test_BrowserOpen_StartFails(t *testing.T) {
	errStart := errors.New("permission denied")
	rec := &startRecorder{err: errStart}
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
	b := &Browser{
		GOOS:   "darwin",
		Getenv: func(string) string { return "" },
		Start:  rec.start,
	}
	err := b.Open(testURL)
	if !errors.Is(err, errStart) {
		t.Fatalf("unexpected error, got %v, want %v", err, errStart)
	}

	// The error must name the program which failed to start.
	if got, want := err.Error(), "failed to start open: permission denied"; got != want {
		t.Fatalf("unexpected error text, got %q, want %q", got, want)
	}
}

func Test_BrowserOpen_NoDisplay(t *testing.T) {
	rec := &startRecorder{}
	b := &Browser{
		GOOS:   "linux",
		Getenv: func(string) string { return "" },
		Start:  rec.start,
	}
	err := b.Open(testURL)
	if !errors.Is(err, ErrNoDisplay) {
		t.Fatalf("unexpected error, got %v, want %v", err, ErrNoDisplay)
	}
	if len(rec.calls) != 0 {
		t.Fatalf("expected nothing to be started, got %q", rec.calls)
	}
}

func Test_New(t *testing.T) {
	b := New()
	if b.GOOS == "" {
		t.Fatal("GOOS is not set")
	}
	if b.Getenv == nil {
		t.Fatal("Getenv is not set")
	}
	if b.Start == nil {
		t.Fatal("Start is not set")
	}
}

// Test_start starts the test binary itself, told to run no tests, so no
// browser is started.
func Test_start(t *testing.T) {
	if err := start(os.Args[0], "-test.run=^$"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func Test_start_NoSuchProgram(t *testing.T) {
	if err := start(filepath.Join(t.TempDir(), "no-such-program")); err == nil {
		t.Fatal("expected an error starting a program which does not exist")
	}
}
<<<<<<< HEAD

// startRecorder records each start attempt and returns the error for that program.
type startRecorder struct {
	errs  map[string]error
	calls [][]string
}

func (s *startRecorder) start(name string, args ...string) error {
	s.calls = append(s.calls, append([]string{name}, args...))
	return s.errs[name]
}
=======
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
