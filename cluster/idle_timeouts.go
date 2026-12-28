package cluster

import "time"

const (
	// ServerReadTimeout is the maximum time to wait for data on a
	// connection. If no data is received within this period, the
	// connection is closed, protecting the service against misbehaving
	// or stalled clients. It is kept well above the client pool's idle
	// timeout (DefaultClientPoolMaxIdleTime) so clients close idle connections
	// first and avoid racing an in-flight server FIN.
	ServerReadTimeout = 60 * time.Second

	// DefaultClientPoolMaxIdleTime is the maximum time a pooled connection may sit
	// idle before the client proactively closes it. It is kept well below the
	// service's ServerReadTimeout (60s) so the client initiates idle closes
	// first and never races an in-flight server FIN.
	DefaultClientPoolMaxIdleTime = 30 * time.Second
)
