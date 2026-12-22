package store

import "github.com/rqlite/rqlite/v10/internal/metrics"

// RaftMetrics returns a sampler source for local Raft progress. It does not
// query SQLite or contact other nodes and can be created before Open.
func (s *Store) RaftMetrics() metrics.Source {
	const (
		role    = "role"
		term    = "term"
		commit  = "commit_index"
		applied = "applied_index"
	)
	return metrics.Source{
		Namespace: "raft",
		Fields: []metrics.Definition{
			{Name: role, Type: metrics.Info, Description: "Local Raft role."},
			{Name: term, Type: metrics.Gauge, Description: "Current election term observed by this node."},
			{Name: commit, Type: metrics.Gauge, Description: "Highest log index known to be committed on this node."},
			{Name: applied, Type: metrics.Gauge, Description: "Last log index sent to the local FSM. SQLite may still be processing it."},
		},
		Read: func() (map[string]any, error) {
			if !s.open.Is() {
				return nil, ErrNotOpen
			}
			// Read applied first so concurrent progress cannot make the
			// applied index appear ahead of the commit index.
			idx := s.raft.AppliedIndex()
			return map[string]any{
				role:    s.raft.State().String(),
				term:    s.raft.CurrentTerm(),
				commit:  s.raft.CommitIndex(),
				applied: idx,
			}, nil
		},
	}
}
