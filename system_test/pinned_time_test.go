package system

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"
	"time"
)

func Test_MultiNodeCluster_PinnedTimeForwardingReplay(t *testing.T) {
	leader := mustNewLeaderNode("leader")
	defer leader.Deprovision()
	follower := mustNewNode("follower", false)
	defer follower.Deprovision()
	if err := follower.Join(leader); err != nil {
		t.Fatal(err)
	}
	if _, err := follower.WaitForLeader(); err != nil {
		t.Fatal(err)
	}
	if follower.Store.IsLeader() {
		t.Fatal("test writes must enter through a follower")
	}
	check := func(body string, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(body, `"error"`) {
			t.Fatalf("HTTP operation failed: %s", body)
		}
	}
	check(follower.ExecuteMulti([]string{
		`CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')), created TEXT DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE log (id INTEGER PRIMARY KEY, ts TEXT)`,
		`CREATE TRIGGER tr AFTER INSERT ON foo BEGIN INSERT INTO log VALUES (NEW.id, datetime('subsec')); END`,
	}))
	check(follower.Execute("INSERT INTO foo(id) VALUES(1)"))
	check(follower.ExecuteParameterized([]any{"INSERT INTO foo(id, ts) VALUES(2, datetime(?, 'subsec'))", "now"}))
	check(follower.RequestMultiParameterized([]any{"INSERT INTO foo(id, ts) VALUES(3, datetime(:when, 'subsec'))", map[string]any{"when": "now"}}))
	check(follower.ExecuteRaw("INSERT INTO foo(id) VALUES(4); INSERT INTO foo(id) VALUES(5);"))
	check(follower.post("http://"+follower.APIAddr+"/db/load", "INSERT INTO foo(id) VALUES(6); INSERT INTO foo(id) VALUES(7);", "text/plain"))
	check(follower.ExecuteWithParams("INSERT INTO foo(id) VALUES(8)", url.Values{
		"queue": {""}, "wait": {""}, "norwtime": {""}, "noparse": {""},
	}))

	const query = "SELECT foo.id, foo.ts, foo.created, log.ts FROM foo JOIN log USING(id) ORDER BY foo.id"
	want, err := leader.QueryStrongConsistency(query)
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		Results []struct {
			Values [][]any `json:"values"`
			Error  string  `json:"error"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(want), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 1 || response.Results[0].Error != "" || len(response.Results[0].Values) != 8 {
		t.Fatalf("forwarded writes did not produce all rows: %s", want)
	}
	values := response.Results[0].Values
	for i, row := range values {
		if len(row) != 4 || row[0] != float64(i+1) {
			t.Fatalf("unexpected row: %v", row)
		}
		ts, ok := row[1].(string)
		if !ok || len(ts) != 23 || row[2] != ts[:19] || row[3] != ts {
			t.Fatalf("default, explicit value, and trigger disagree on the statement time: %v", row)
		}
	}
	if values[3][1] != values[4][1] || values[5][1] != values[6][1] {
		t.Fatal("SQL-text substatements did not share one pinned time")
	}

	// A late joiner must replay the SQL at the original millisecond times,
	// including the times stamped by the forwarding node's HTTP parser.
	time.Sleep(100 * time.Millisecond)
	late := mustNewNode("late", false)
	defer late.Deprovision()
	if err := late.Join(leader); err != nil {
		t.Fatal(err)
	}
	if _, err := late.WaitForLeader(); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Node{follower, late} {
		if !trueOrTimeout(func() bool {
			got, err := node.QueryNoneConsistency(query)
			return err == nil && got == want
		}, 10*time.Second) {
			got, err := node.QueryNoneConsistency(query)
			t.Fatalf("node %s did not reproduce forwarded times: got %s (err=%v), want %s", node.ID, got, err, want)
		}
	}
}
