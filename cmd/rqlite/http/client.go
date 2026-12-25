package http

import (
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/url"
	"os"
	"time"
)

// ErrNoAvailableHost indicates that the client could not find an available host to send the request to.
var ErrNoAvailableHost = fmt.Errorf("no host available to perform the request")

// ErrTooManyRedirects indicates that the client exceeded the maximum number of redirects
var ErrTooManyRedirects = fmt.Errorf("maximum leader redirect limit exceeded")

// HostChangedError indicates that the underlying request was executed on a
// host different from the one the caller anticipated.
type HostChangedError struct {
	NewHost string
}

func (he *HostChangedError) Error() string {
	return fmt.Sprintf("HostChangedErr: new host is '%s'", he.NewHost)
}

// ConfigFunc is an option applied to a Client by NewClient.
type ConfigFunc func(*Client)

// Client is a wrapper around stock `http.Client` that adds "retry on another host" behaviour
// based on the supplied configuration.
//
// The client will fall back and try other nodes when the current node is unavailable, and would stop trying
// after exhausting the list of supplied hosts.
//
// Note:
//
// This type is not goroutine safe.
// A node is considered unavailable if the client is not reachable via the network.
// TODO: make the unavailability condition for the client more dynamic.
type Client struct {
	*http.Client
	scheme string
	hosts  []string
	Prefix string

	username string
	password string
	logger   *log.Logger

	// currentHost keeps track of the last available host
	currentHost int
	maxRedirect int
}

// NewClient creates a default client that sends `execute` and query `requests` against the
// rqlited nodes supplied via `hosts` argument.
func NewClient(client *http.Client, hosts []string, configFuncs ...ConfigFunc) *Client {
	cl := &Client{
		Client:      client,
		hosts:       hosts,
		scheme:      "http",
		maxRedirect: 21,
		Prefix:      "/",
		logger:      log.New(os.Stderr, "[client] ", log.LstdFlags),
	}

	for _, f := range configFuncs {
		f(cl)
	}

	return cl
}

// WithScheme changes the default scheme used i.e "http".
func WithScheme(scheme string) ConfigFunc {
	return func(client *Client) {
		client.scheme = scheme
	}
}

// WithPrefix sets the prefix to be used when issuing HTTP requests against one of
// the rqlited nodes.
func WithPrefix(prefix string) ConfigFunc {
	return func(client *Client) {
		client.Prefix = prefix
	}
}

// WithLogger changes the default logger to the one provided.
func WithLogger(logger *log.Logger) ConfigFunc {
	return func(client *Client) {
		client.logger = logger
	}
}

// WithBasicAuth adds basic authentication behaviour to the client's request.
// An empty username disables basic authentication.
func WithBasicAuth(username, password string) ConfigFunc {
	return func(client *Client) {
		client.username = username
		client.password = password
	}
}

// WithoutTimeout returns a shallow copy of the Client whose underlying
// http.Client has no overall request timeout, while sharing the same Transport,
// hosts, credentials, and configuration as the receiver. It is intended for
// long-running streaming uploads (e.g. boot and restore) where a fixed
// whole-request deadline is inappropriate; liveness is instead governed by the
// Transport's connection-level timeouts. The receiver is left unmodified.
func (c *Client) WithoutTimeout() *Client {
	return c.withTimeout(0)
}

// WithMinTimeout returns a shallow copy of the Client whose overall request
// timeout is at least d. A Client with a longer timeout, or with no timeout
// at all, keeps what it has. It is intended for requests which are expected
// to take longer than most (e.g. backup and dump), but which should still be
// bounded. The receiver is left unmodified.
func (c *Client) WithMinTimeout(d time.Duration) *Client {
	if c.Timeout == 0 || c.Timeout >= d {
		return c.withTimeout(c.Timeout)
	}
	return c.withTimeout(d)
}

// withTimeout returns a shallow copy of the Client whose underlying
// http.Client has the given overall request timeout.
func (c *Client) withTimeout(d time.Duration) *Client {
	httpClient := *c.Client
	httpClient.Timeout = d

	clientCopy := *c
	clientCopy.Client = &httpClient
	return &clientCopy
}

// Scheme returns the scheme, "http" or "https", the client uses to talk to
// its hosts.
func (c *Client) Scheme() string {
	return c.scheme
}

// Host returns the address, in host:port form, of the host the client is
// currently using. It changes when the client fails over to another host.
func (c *Client) Host() string {
	return c.hosts[c.currentHost]
}

// GetDirect sends a GET request to the exact URL provided, with authentication
// but without host override or failover. Use this when you need to target a
// specific node rather than any node in the cluster.
func (c *Client) GetDirect(u string) (resp *http.Response, err error) {
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	c.setBasicAuth(req)
	return c.Client.Do(req)
}

// Get sends GET requests to one of the hosts known to the client.
func (c *Client) Get(u string) (resp *http.Response, err error) {
	up, err := url.Parse(u)
	if err != nil {
		return nil, err
	}
	return c.doRequest(http.MethodGet, up, nil, nil)
}

// Post sends POST requests to one of the hosts known to the client.
func (c *Client) Post(u string, body io.Reader) (resp *http.Response, err error) {
	up, err := url.Parse(u)
	if err != nil {
		return nil, err
	}
	return c.doRequest(http.MethodPost, up, body, nil)
}

// PostWithHeaders sends POST requests with custom headers to one of the hosts known to the client.
func (c *Client) PostWithHeaders(u string, body io.Reader, headers http.Header) (resp *http.Response, err error) {
	up, err := url.Parse(u)
	if err != nil {
		return nil, err
	}
	return c.doRequest(http.MethodPost, up, body, headers)
}

// Delete sends DELETE requests to one of the hosts known to the client.
func (c *Client) Delete(u string, body io.Reader) (resp *http.Response, err error) {
	up, err := url.Parse(u)
	if err != nil {
		return nil, err
	}
	return c.doRequest(http.MethodDelete, up, body, nil)
}

// Query sends GET requests to one of the hosts known to the client.
func (c *Client) Query(url *url.URL) (*http.Response, error) {
	return c.doRequest(http.MethodGet, url, nil, nil)
}

// Execute sends POST requests to one of the hosts known to the client
func (c *Client) Execute(url *url.URL, body io.Reader) (*http.Response, error) {
	return c.doRequest(http.MethodPost, url, body, nil)
}

func (c *Client) doRequest(method string, url *url.URL, body io.Reader, headers http.Header) (*http.Response, error) {
	triedHosts := 0
	for triedHosts < len(c.hosts) {
		host := c.hosts[c.currentHost]
		url.Scheme = c.scheme
		url.Host = host
		urlStr := url.String()

		resp, err := c.requestFollowRedirect(method, urlStr, body, headers)

		// Found a responsive node
		if err == nil {
			if triedHosts > 0 {
				return resp, &HostChangedError{NewHost: host}
			}
			return resp, nil
		}

		// If we did too many redirects, we will consider the host as unavailable as well,
		// and we will retry the request from another host
		if err == ErrTooManyRedirects {
			c.logger.Printf("too many redirects from host: '%s'", host)
		}

		c.logger.Printf("host '%s' is unavailable, retrying with the next available host", host)
		triedHosts++
		c.nextHost()
	}

	c.logger.Printf("none of the available hosts are responsive")
	return nil, ErrNoAvailableHost
}

func (c *Client) nextHost() {
	c.currentHost = (c.currentHost + 1) % len(c.hosts)
}

func (c *Client) requestFollowRedirect(method string, urlStr string, body io.Reader, headers http.Header) (*http.Response, error) {
	req, err := http.NewRequest(method, urlStr, body)
	if err != nil {
		return nil, err
	}
	nRedirects := 0
	for {
		maps.Copy(req.Header, headers)
		c.setBasicAuth(req)

		resp, err := c.Client.Do(req)
		if err != nil {
			return nil, err
		}

		if resp.StatusCode == http.StatusMovedPermanently {
			// This response is not returned to the caller, so release it here.
			resp.Body.Close()
			nRedirects++
			if nRedirects > c.maxRedirect {
				return nil, ErrTooManyRedirects
			}
			loc := resp.Header.Get("Location")
			if loc == "" {
				return nil, fmt.Errorf("redirect from %s has no Location header", urlStr)
			}
			if req.GetBody != nil {
				body, err = req.GetBody()
				if err != nil {
					return nil, err
				}
			}
			nextReq, err := http.NewRequest(method, loc, body)
			if err != nil {
				return nil, err
			}
			// Recreated bodies are ReadClosers, so NewRequest cannot infer GetBody.
			nextReq.GetBody = req.GetBody
			req = nextReq
			urlStr = loc
			continue
		}

		return resp, nil
	}
}

func (c *Client) setBasicAuth(req *http.Request) {
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}
}
