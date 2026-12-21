// Package browser opens URLs in the user's default web browser.
package browser

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
)

// ErrNoDisplay is returned when the only way to open a browser is xdg-open,
// and there is no graphical session for it to open one in. This is usual when
// logged in over SSH.
var ErrNoDisplay = errors.New("xdg-open needs a display, and none of BROWSER, DISPLAY or WAYLAND_DISPLAY is set")

<<<<<<< HEAD
// Command returns the name and arguments of the first program Open would
// try for url on the operating system goos with the environment variables
// returned by getenv. It runs nothing.
//
// On darwin the program is open, and on windows it is rundll32. On any other
// system it comes from the BROWSER environment variable, which holds one or
// more commands separated by colons. Blank entries are skipped. Each command
// is split on whitespace, and each %s in its arguments is replaced by url.
// If there is no %s, url is added as the last argument.
//
// If BROWSER has no commands the program is xdg-open. It needs a graphical
// session, so ErrNoDisplay is returned if neither DISPLAY nor WAYLAND_DISPLAY
// is set.
func Command(goos string, getenv func(string) string, url string) (string, []string, error) {
	cmds, err := commands(goos, getenv, url)
	if err != nil {
		return "", nil, err
	}
	return cmds[0].name, cmds[0].args, nil
}

type command struct {
	name string
	args []string
}

func commands(goos string, getenv func(string) string, url string) ([]command, error) {
	switch goos {
	case "darwin":
		return []command{{"open", []string{url}}}, nil
	case "windows":
		return []command{{"rundll32", []string{"url.dll,FileProtocolHandler", url}}}, nil
	}

	var cmds []command
	for entry := range strings.SplitSeq(getenv("BROWSER"), ":") {
		fields := strings.Fields(entry)
		if len(fields) == 0 {
			continue
		}
=======
// Command returns the name and arguments of the program which opens url in
// the default browser, on the operating system goos and with the environment
// variables returned by getenv. It runs nothing.
//
// On darwin the program is open, and on windows it is rundll32. On any other
// system it comes from the BROWSER environment variable, which holds one or
// more commands separated by colons. The first command is used. It is split
// on whitespace, and each %s in its arguments is replaced by url. If there is
// no %s, url is added as the last argument.
//
// If BROWSER is not set the program is xdg-open. It needs a graphical
// session, so ErrNoDisplay is returned if neither DISPLAY nor WAYLAND_DISPLAY
// is set.
func Command(goos string, getenv func(string) string, url string) (string, []string, error) {
	switch goos {
	case "darwin":
		return "open", []string{url}, nil
	case "windows":
		return "rundll32", []string{"url.dll,FileProtocolHandler", url}, nil
	}

	first, _, _ := strings.Cut(getenv("BROWSER"), ":")
	if fields := strings.Fields(first); len(fields) > 0 {
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
		name, args := fields[0], fields[1:]
		hasURL := false
		for i, arg := range args {
			if strings.Contains(arg, "%s") {
				args[i] = strings.ReplaceAll(arg, "%s", url)
				hasURL = true
			}
		}
		if !hasURL {
			args = append(args, url)
		}
<<<<<<< HEAD
		cmds = append(cmds, command{name, args})
	}
	if len(cmds) > 0 {
		return cmds, nil
	}

	if getenv("DISPLAY") == "" && getenv("WAYLAND_DISPLAY") == "" {
		return nil, ErrNoDisplay
	}
	return []command{{"xdg-open", []string{url}}}, nil
=======
		return name, args, nil
	}

	if getenv("DISPLAY") == "" && getenv("WAYLAND_DISPLAY") == "" {
		return "", nil, ErrNoDisplay
	}
	return "xdg-open", []string{url}, nil
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
}

// Browser opens URLs in the user's default web browser.
type Browser struct {
	// GOOS is the operating system the browser runs on, in the form used by
	// runtime.GOOS.
	GOOS string

	// Getenv returns the value of the named environment variable, or the
	// empty string if it is not set, as os.Getenv does.
	Getenv func(key string) string

	// Start starts the program with the given name and arguments, and returns
	// without waiting for it to exit.
	Start func(name string, args ...string) error
}

// New returns a Browser for the system and environment this process runs in.
func New() *Browser {
	return &Browser{
		GOOS:   runtime.GOOS,
		Getenv: os.Getenv,
		Start:  start,
	}
}

<<<<<<< HEAD
// Open opens url in the default browser. When BROWSER supplies multiple
// commands, Open tries them in order until one starts. If none start, it
// returns the errors for all attempts. A nil error does not mean a browser
// window appeared.
func (b *Browser) Open(url string) error {
	cmds, err := commands(b.GOOS, b.Getenv, url)
	if err != nil {
		return err
	}
	var errs []error
	for _, cmd := range cmds {
		if err := b.Start(cmd.name, cmd.args...); err != nil {
			errs = append(errs, fmt.Errorf("failed to start %s: %w", cmd.name, err))
			continue
		}
		return nil
	}
	return errors.Join(errs...)
=======
// Open opens url in the default browser. It returns as soon as the program
// which opens the browser has started, so a nil error does not mean a browser
// window appeared. Any error returned names that program.
func (b *Browser) Open(url string) error {
	name, args, err := Command(b.GOOS, b.Getenv, url)
	if err != nil {
		return err
	}
	if err := b.Start(name, args...); err != nil {
		return fmt.Errorf("failed to start %s: %w", name, err)
	}
	return nil
>>>>>>> b5f24de9 (Add a package which opens a URL in the default browser)
}

// start runs the program with the given name and arguments, and returns
// without waiting for it to exit. The program is run directly, not through a
// shell, so no part of an argument is ever interpreted as shell syntax.
func start(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	if err := cmd.Start(); err != nil {
		return err
	}

	// This process may run for a long time after the program exits. Wait for
	// it, so it does not remain as a zombie process until then.
	go cmd.Wait()
	return nil
}
