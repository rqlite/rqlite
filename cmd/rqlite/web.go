package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"

	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

func consoleURL(client *httpcl.Client) (string, error) {
	u := url.URL{Scheme: client.Scheme(), Host: client.Host()}
	// Browsers may refuse wildcard addresses such as 0.0.0.0 and [::].
	if net.ParseIP(u.Hostname()).IsUnspecified() {
		port := u.Port()
		u.Host = "localhost"
		if port != "" {
			u.Host = net.JoinHostPort(u.Host, port)
		}
	}
	return url.JoinPath(u.String(), client.Prefix, "console/")
}

func web(out io.Writer, client *httpcl.Client, open func(string) error) error {
	u, err := consoleURL(client)
	if err != nil {
		return err
	}

	// Check this node without failing over. Only the probe uses the shell's
	// credentials, since the browser URL is visible in process arguments.
	resp, err := client.GetDirect(u)
	if err != nil {
		return fmt.Errorf("failed to reach web console: %w", err)
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return fmt.Errorf("unauthorized to access web console at %s", u)
	case http.StatusNotFound:
		return fmt.Errorf("no web console at %s, the node may be running an older version of rqlite", u)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("web console at %s returned %s", u, resp.Status)
	}

	fmt.Fprintf(out, "Opening the rqlite web console at %s\n", u)
	if err := open(u); err != nil {
		fmt.Fprintf(out, "Could not open a browser: %v\n", err)
	}
	return nil
}
