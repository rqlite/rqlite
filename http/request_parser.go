package http

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
)

var (
	// ErrNoStatements is returned when a request is empty
	ErrNoStatements = errors.New("no statements")

	// ErrInvalidJSON is returned when a body is not valid JSON
	ErrInvalidJSON = errors.New("invalid JSON body")

	// ErrInvalidRequest is returned when a request cannot be parsed.
	ErrInvalidRequest = errors.New("invalid request")

	// ErrUnsupportedType is returned when a request contains an unsupported type.
	ErrUnsupportedType = errors.New("unsupported type")
)

const seedLength = 32

// ParseRequest generates a set of Statements by decoding the data read
// from the given io.Reader. Each Statement is stamped with the time on this
// node at the moment it is generated.
func ParseRequest(r io.Reader) ([]*command.Statement, error) {
	if r == nil {
		return nil, ErrNoStatements
	}

	dec := json.NewDecoder(r)
	dec.UseNumber()
	t, err := dec.Token()
	if err != nil {
		return nil, ErrInvalidJSON
	}
	// A nil statement slice is encoded as null and represents an empty request.
	if t == nil {
		if _, err := dec.Token(); err != io.EOF {
			return nil, ErrInvalidRequest
		}
		return nil, ErrNoStatements
	}
	if t != json.Delim('[') {
		return nil, ErrInvalidRequest
	}

	// OK, we have confirmed we've got an array of statements. Next we need
	// to determine if the statements are simple strings, or parameterized
	// statements.
	var stmts []*command.Statement
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return nil, ErrInvalidJSON
		}

		s, ok := t.(string)
		if ok {
			// Simple string statement.
			stmt, err := newStatement(s)
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, stmt)
		} else if t == json.Delim('[') {
			// It's parameterized. We need to parse the array of objects, the
			// first of which is the SQL string, and the rest are the parameters.
			var items []any
			for dec.More() {
				var item any
				if err := dec.Decode(&item); err != nil {
					return nil, ErrInvalidJSON
				}
				items = append(items, item)
			}
			// Consume the closing bracket.
			t, err := dec.Token()
			if err != nil {
				return nil, ErrInvalidJSON
			}
			if t != json.Delim(']') {
				return nil, ErrInvalidRequest
			}

			// The first item should be the SQL string.
			if len(items) == 0 {
				return nil, ErrInvalidRequest
			}

			sql, ok := items[0].(string)
			if !ok {
				return nil, ErrInvalidRequest
			}

			stmt, err := newStatement(sql)
			if err != nil {
				return nil, err
			}
			if len(items) == 1 {
				stmts = append(stmts, stmt)
				continue
			}

			// The rest of the items should be the parameters.
			for i := range items[1:] {
				m, ok := items[i+1].(map[string]any)
				if ok {
					for k, v := range m {
						p, err := makeParameter(k, v)
						if err != nil {
							return nil, err
						}
						stmt.Parameters = append(stmt.Parameters, p)
					}
				} else {
					p, err := makeParameter("", items[i+1])
					if err != nil {
						return nil, err
					}
					stmt.Parameters = append(stmt.Parameters, p)
				}
			}
			stmts = append(stmts, stmt)
		} else {
			return nil, ErrInvalidRequest
		}
	}

	// Check that the array of statements is closed.
	t, err = dec.Token()
	if err != nil {
		return nil, ErrInvalidJSON
	}
	if t != json.Delim(']') {
		return nil, ErrInvalidRequest
	}

	// The array must be the only value in the body. Anything other than
	// trailing whitespace -- a second JSON value, or junk -- is an error.
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrInvalidRequest
	}

	if len(stmts) == 0 {
		return nil, ErrNoStatements
	}

	return stmts, nil
}

// newStatement returns a Statement for the given SQL, stamped with the
// current time on this node populated with a seed.
func newStatement(sql string) (*command.Statement, error) {
	seed := make([]byte, seedLength)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	return &command.Statement{
		Sql:       sql,
		Timestamp: &command.Timestamp{UnixNano: time.Now().UnixNano()},
		Seed:      seed,
	}, nil
}

func makeParameter(name string, i any) (*command.Parameter, error) {
	// Check if the value is a JSON number, and if so, convert it to an int64 or float64.
	// Then let the switch statement below handle it.
	if num, ok := i.(json.Number); ok {
		i64, err := num.Int64()
		if err == nil {
			i = i64
		} else {
			f64, err := num.Float64()
			if err != nil {
				return nil, fmt.Errorf("invalid number %s", num.String())
			}
			i = f64
		}
	}

	switch v := i.(type) {
	case int:
		return &command.Parameter{
			Value: &command.Parameter_I{
				I: int64(v),
			},
			Name: name,
		}, nil
	case int64:
		return &command.Parameter{
			Value: &command.Parameter_I{
				I: v,
			},
			Name: name,
		}, nil
	case float64:
		return &command.Parameter{
			Value: &command.Parameter_D{
				D: v,
			},
			Name: name,
		}, nil
	case bool:
		return &command.Parameter{
			Value: &command.Parameter_B{
				B: v,
			},
			Name: name,
		}, nil
	case []byte:
		return &command.Parameter{
			Value: &command.Parameter_Y{
				Y: v,
			},
			Name: name,
		}, nil
	case string:
		b, err := db.ParseHex(v)
		if err != nil {
			return &command.Parameter{
				Value: &command.Parameter_S{
					S: v,
				},
				Name: name,
			}, nil
		}
		return &command.Parameter{
			Value: &command.Parameter_Y{
				Y: b,
			},
			Name: name,
		}, nil
	case []any:
		b := make([]byte, len(v))
		for i, e := range v {
			vv, ok := e.(json.Number)
			if !ok {
				return nil, fmt.Errorf("%w %T", ErrUnsupportedType, e)
			}
			i64, err := vv.Int64()
			if err != nil {
				return nil, fmt.Errorf("%w %s", ErrUnsupportedType, vv)
			}
			if uint64(i64) > 255 {
				return nil, fmt.Errorf("%w %s", ErrUnsupportedType, vv)
			}
			b[i] = byte(i64)
		}
		return &command.Parameter{
			Value: &command.Parameter_Y{
				Y: b,
			},
			Name: name,
		}, nil
	case nil:
		return &command.Parameter{
			Value: nil,
			Name:  name,
		}, nil
	default:
		return nil, fmt.Errorf("%w %T", ErrUnsupportedType, i)
	}
}
