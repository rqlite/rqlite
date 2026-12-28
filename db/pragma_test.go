package db

import (
	"context"
	"testing"
)

// Test_InternalPragma_FailedSetting verifies that a rejected synchronous
// mode change leaves the same connection usable with its settings intact.
func Test_InternalPragma_FailedSetting(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	ctx := context.Background()
	conn, err := db.AcquireWriter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.SetBusyTimeout(123); err != nil {
		t.Fatal(err)
	}
	before, err := conn.SynchronousMode()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	// SQLite forbids changes to synchronous inside a transaction.
	if err := conn.SetSynchronousMode(SynchronousNormal); err == nil {
		t.Error("expected synchronous change to fail")
	}
	if err := conn.exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if got, err := conn.SynchronousMode(); err != nil || got != before {
		t.Errorf("synchronous = %d, %v, want %d", got, err, before)
	}
	if got, err := conn.BusyTimeout(); err != nil || got != 123 {
		t.Errorf("busy timeout = %d, %v, want 123", got, err)
	}
}
