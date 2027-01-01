package store

import (
	"errors"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/rqlite/go-sqlite3"
	"github.com/rqlite/rqlite/v10/command/proto"
)

// Test_FSMApplyFatal verifies that a malformed command reports its index and
// error to the fatal handler without advancing the last applied index or term.
func Test_FSMApplyFatal(t *testing.T) {
	s := New(&Config{Dir: t.TempDir()}, nil)
	s.cmdProc = NewCommandProcessor(s.logger, nil)
	s.fsmIdx.Store(12)
	s.fsmTerm.Store(2)

	var failedIndex uint64
	var applyErr error
	s.applyFatalFn = func(index uint64, err error) {
		failedIndex, applyErr = index, err
	}
	entry := &raft.Log{Index: 13, Term: 3, Type: raft.LogCommand, Data: []byte{0xff}}
	NewFSM(s).Apply(entry)
	if failedIndex != entry.Index || applyErr == nil {
		t.Fatalf("expected fatal error at index %d, got index %d, error %v", entry.Index, failedIndex, applyErr)
	}
	if s.fsmIdx.Load() != 12 || s.fsmTerm.Load() != 2 {
		t.Fatal("failed command advanced the FSM")
	}
}

// Test_FSMApplyFatalSQLite verifies that a fatal SQLite write error reaches
// both the handler and the caller when the handler returns.
func Test_FSMApplyFatalSQLite(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	var applyErr error
	s.applyFatalFn = func(_ uint64, err error) { applyErr = err }
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)

	fsm := NewFSM(s)
	apply := func(index uint64, stmt string) *fsmExecuteQueryResponse {
		data := mustMarshalWriteCommand(t, proto.Command_COMMAND_TYPE_EXECUTE, stmt)
		return fsm.Apply(&raft.Log{Index: index, Type: raft.LogCommand, Data: data}).(*fsmExecuteQueryResponse)
	}
	setup, check := corruptIndexStatements()
	for i, stmt := range setup {
		r := apply(uint64(i+1), stmt)
		if r.error != nil || len(r.results) != 1 || r.results[0].GetE().GetError() != "" {
			t.Fatalf("setup failed: %+v", r)
		}
	}
	r := apply(uint64(len(setup)+1), check)
	if !errors.Is(applyErr, sqlite3.ErrCorruptVTab) || r.error != applyErr {
		t.Fatalf("expected SQLITE_CORRUPT_VTAB, handler got %v, caller got %v", applyErr, r.error)
	}
}

func Test_FSMSnapshot_Finalizer(t *testing.T) {
	finalizerCalled := false
	f := FSMSnapshot{
		Finalizer: func(sink raft.SnapshotSink) error {
			finalizerCalled = true
			return nil
		},
		FSMSnapshot: &mockRaftSnapshot{},
		logger:      nil,
	}

	if err := f.Persist(&mockSnapshotSink{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !finalizerCalled {
		t.Fatalf("finalizer was not called")
	}
}

func Test_FSMSnapshot_OnRelease_OK(t *testing.T) {
	onReleaseCalled := false
	invoked := false
	succeeded := false

	f := FSMSnapshot{
		OnRelease: func(i, s bool) {
			onReleaseCalled = true
			invoked = i
			succeeded = s
		},
		FSMSnapshot: &mockRaftSnapshot{},
		logger:      nil,
	}

	if err := f.Persist(&mockSnapshotSink{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	f.Release()
	if !onReleaseCalled {
		t.Fatalf("OnRelease was not called")
	}
	if !invoked {
		t.Fatalf("OnRelease invoked argument incorrect")
	}
	if !succeeded {
		t.Fatalf("OnRelease succeeded argument incorrect")
	}
}

func Test_FSMSnapshot_OnRelease_NotInvoked(t *testing.T) {
	onReleaseCalled := false
	invoked := false

	f := FSMSnapshot{
		OnRelease: func(i, s bool) {
			onReleaseCalled = true
			invoked = i
		},
		FSMSnapshot: &mockRaftSnapshot{},
		logger:      nil,
	}

	f.Release()
	if !onReleaseCalled {
		t.Fatalf("OnRelease was not called")
	}
	if invoked {
		t.Fatalf("OnRelease invoked argument incorrect")
	}
}

func Test_FSMSnapshot_OnRelease_NotSucceeded(t *testing.T) {
	onReleaseCalled := false
	invoked := false
	succeeded := false

	f := FSMSnapshot{
		OnRelease: func(i, s bool) {
			onReleaseCalled = true
			invoked = i
			succeeded = s
		},
		FSMSnapshot: &mockRaftSnapshot{forceErr: true},
		logger:      nil,
	}

	f.Persist(&mockSnapshotSink{})

	f.Release()
	if !onReleaseCalled {
		t.Fatalf("OnRelease was not called")
	}
	if !invoked {
		t.Fatalf("OnRelease invoked argument incorrect")
	}
	if succeeded {
		t.Fatalf("OnRelease succeeded argument incorrect")
	}
}

type mockRaftSnapshot struct {
	forceErr bool
}

func (m *mockRaftSnapshot) Persist(sink raft.SnapshotSink) error {
	if m.forceErr {
		return errors.New("forced error")
	}
	return nil
}

func (m *mockRaftSnapshot) Release() {
}
