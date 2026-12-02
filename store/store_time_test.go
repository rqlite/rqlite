package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/command/proto"
)

func Test_SingleNode_TimeReadRouting(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// Establish a strong read in this term so linearizable requests do not
	// need their initial upgrade to strong consistency.
	prime := queryRequestFromString("SELECT 1", false, false, false)
	prime.Level = proto.ConsistencyLevel_STRONG
	if _, _, _, err := s.Query(ctx, prime); err != nil {
		t.Fatal(err)
	}

	for _, level := range []proto.ConsistencyLevel{
		proto.ConsistencyLevel_NONE, proto.ConsistencyLevel_WEAK,
		proto.ConsistencyLevel_LINEARIZABLE, proto.ConsistencyLevel_STRONG, proto.ConsistencyLevel_AUTO,
	} {
		for _, tx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%t", level, tx), func(t *testing.T) {
				const query = "SELECT datetime('now') = '2001-09-09 01:46:40'"
				stamp := &proto.Timestamp{UnixNano: time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC).UnixNano()}
				req := &proto.Request{
					Transaction: tx,
					PinTime:     true,
					Statements:  []*proto.Statement{{Sql: query, Timestamp: stamp}},
				}
				// Queries always use a reader, even at strong consistency and
				// even if an internal caller sets PinTime explicitly.
				rows, _, _, err := s.Query(ctx, &proto.QueryRequest{Request: req, Level: level, LinearizableTimeout: int64(5 * time.Second)})
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].Error != "" || asJSON(rows[0].Values) != `[[0]]` {
					t.Fatalf("query unexpectedly used pinned time: %v", rows)
				}

				results, nRW, index, err := s.Request(ctx, &proto.ExecuteQueryRequest{Request: req, Level: level, LinearizableTimeout: int64(5 * time.Second)})
				if err != nil {
					t.Fatal(err)
				}
				want := `[[0]]`
				if level == proto.ConsistencyLevel_STRONG {
					want = `[[1]]`
					if index == 0 {
						t.Fatal("strong request did not go through Raft")
					}
				} else if index != 0 {
					t.Fatal("read-only request unexpectedly went through Raft")
				}
				if nRW != 0 || len(results) != 1 || results[0].GetQ() == nil || results[0].GetQ().Error != "" || asJSON(results[0].GetQ().Values) != want {
					t.Fatalf("unexpected request time: got %v, want %s", results, want)
				}
			})
		}
	}
}
