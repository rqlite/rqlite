package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"

	"github.com/rqlite/rqlite/v10/cmd/rqlite/browser"
	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

// consoleURL returns the URL of the web console of the node at addr. addr is
// the address the shell uses to reach the node, usually in host:port form,
// and prefix is the HTTP URL prefix the shell uses for every request.
//
// The URL never contains credentials. The program which opens the browser is
// given the URL as an argument, and the arguments of a program can be read by
// other users of the machine. The browser asks for credentials itself if the
// node needs them.
func consoleURL(scheme, addr, prefix string) string {
	u := url.URL{
		Scheme: scheme,
		Host:   addr,
		Path:   prefix + "console/",
	}

	// An unspecified address, such as 0.0.0.0, means every address of the
	// local machine to a node which listens on it. It is not an address to
	// connect to, and many browsers refuse it.
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && ip.IsUnspecified() {
		if port := u.Port(); port != "" {
			u.Host = net.JoinHostPort("localhost", port)
		} else {
			u.Host = "localhost"
		}
	}
	return u.String()
}

// console opens the web console of a node in the user's browser.
type console struct {
	// get sends a GET request to the given URL.
	get func(u string) (*http.Response, error)

	// open opens the given URL in the user's browser.
	open func(u string) error

	// out is where messages for the user are written.
	out io.Writer
}

// Open opens the web console at the given URL in the user's browser.
//
// It first requests the URL itself, and returns an error without opening
// anything if the node does not serve a console there. A node running an
// older version of rqlite has no console.
//
// It then writes the URL to out and opens the browser. A browser which fails
// to open is reported on out and is not an error. This is expected when the
// shell runs on a machine without a display, and the user can still open the
// URL written to out on another machine.
func (c *console) Open(u string) error {
	resp, err := c.get(u)
	if err != nil {
		return fmt.Errorf("failed to reach web console: %w", err)
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		return fmt.Errorf("unauthorized to access web console at %s", u)
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("no web console at %s, the node may be running an older version of rqlite", u)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return fmt.Errorf("web console at %s is not available, server responded with %s", u, resp.Status)
	}

	fmt.Fprintf(c.out, "Opening %s in your browser\n", u)
	if err := c.open(u); err != nil {
		fmt.Fprintf(c.out, "Could not open a browser: %v\n", err)
	}
	return nil
}

// web opens the web console of the node the shell is connected to.
func web(out io.Writer, client *httpcl.Client, b *browser.Browser) error {
	c := &console{
		get:  client.GetDirect,
		open: b.Open,
		out:  out,
	}
	return c.Open(consoleURL(client.Scheme(), client.Host(), client.Prefix))
}
