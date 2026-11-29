package db

import (
	"testing"

	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

func Test_DBVacuum(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	testQ := func() {
		t.Helper()
		q, err := db.QueryStringStmt("SELECT * FROM foo")
		if err != nil {
			t.Fatalf("failed to query empty table: %s", err.Error())
		}
		if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(q); exp != got {
			t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
		}
	}

	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}

	// Confirm VACUUM works without error and that only the WAL file is altered.
	sumDBPre, err := db.DBSum()
	if err != nil {
		t.Fatalf("failed to get DB checksum: %s", err.Error())
	}
	sumWALPre, err := db.WALSum()
	if err != nil {
		t.Fatalf("failed to get WAL checksum: %s", err.Error())
	}

	if err := db.Vacuum(); err != nil {
		t.Fatalf("failed to vacuum database: %s", err.Error())
	}
	testQ()

	sumDBPost, err := db.DBSum()
	if err != nil {
		t.Fatalf("failed to get DB checksum: %s", err.Error())
	}
	sumWALPost, err := db.WALSum()
	if err != nil {
		t.Fatalf("failed to get WAL checksum: %s", err.Error())
	}

	if sumDBPost != sumDBPre {
		t.Fatalf("DB sum changed after VACUUM")
	}
	if sumWALPost == sumWALPre {
		t.Fatalf("WAL sum did not change after VACUUM")
	}
}
