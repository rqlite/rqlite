package db

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"

	"github.com/rqlite/go-sqlite3"
)

// internalPragma runs one maintenance PRAGMA and returns its single-column
// results, if any. Both arguments must come from rqlite, never from client SQL.
func (c *Conn) internalPragma(name, value string) ([]string, error) {
	var result []string
	err := c.conn.Raw(func(raw any) error {
		var err error
		result, err = runPragma(raw.(*sqlite3.SQLiteConn), name, value)
		return err
	})
	return result, err
}

// internalPragma borrows a connection for one maintenance PRAGMA.
func (p *pool) internalPragma(name, value string) ([]string, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.internalPragma(name, value)
}

// runPragma consumes and closes all rows while the caller holds the
// driver connection. An empty value selects the argument-free form.
func runPragma(conn *sqlite3.SQLiteConn, name, value string) (result []string, retErr error) {
	stmt := "PRAGMA " + name
	if value != "" {
		stmt += "=" + value
	}
	rows, err := conn.Query(stmt, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := rows.Close(); retErr == nil {
			retErr = err
		}
	}()
	row := make([]driver.Value, len(rows.Columns()))
	for {
		if err := rows.Next(row); err == io.EOF {
			return result, nil
		} else if err != nil {
			return nil, err
		}
		if len(row) != 1 {
			return nil, fmt.Errorf("PRAGMA %s returned %d columns, want 1", name, len(row))
		}
		result = append(result, fmt.Sprint(row[0]))
	}
}
