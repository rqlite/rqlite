package metrics

import (
	"bufio"
	"compress/gzip"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

const (
	stateFile    = "samples.gob.gz"
	stateVersion = 1
)

// Gob preserves the concrete numeric types in Sample.Values, including
// counters and Raft indexes too large to represent exactly as float64.
type persistedState struct {
	Version int
	NodeID  string
	Samples []Sample
}

// persist replaces the entire window after each collection. The copy from
// All lets readers continue while we compress and write the samples.
func (s *Sampler) persist() error {
	if s.cfg.Dir == "" {
		return nil
	}
	// Retry directory creation on each pass in case storage was unavailable.
	if err := fsutil.EnsureDirExists(s.cfg.Dir); err != nil {
		return err
	}
	state := persistedState{Version: stateVersion, NodeID: s.cfg.NodeID, Samples: s.All()}
	f, err := os.CreateTemp(s.cfg.Dir, stateFile+".tmp-*")
	if err != nil {
		return err
	}
	defer fsutil.Remove(f.Name())

	gz := gzip.NewWriter(f)
	encodeErr := gob.NewEncoder(gz).Encode(&state)
	if err := errors.Join(encodeErr, gz.Close(), f.Close()); err != nil {
		return err
	}
	// A restart should see a complete window. We don't need to sync it to disk.
	return fsutil.Rename(f.Name(), filepath.Join(s.cfg.Dir, stateFile))
}

// restore validates the complete file before adding any samples, so a bad
// file leaves the sampler empty. The current retention limits still apply.
func (s *Sampler) restore() error {
	if s.cfg.Dir == "" {
		return nil
	}
	f, err := os.Open(filepath.Join(s.cfg.Dir, stateFile))
	if errors.Is(err, os.ErrNotExist) {
		return fsutil.EnsureDirExists(s.cfg.Dir)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()

	var state persistedState
	r := bufio.NewReader(gz)
	if err := gob.NewDecoder(r).Decode(&state); err != nil {
		return err
	}
	// Gob can finish before gzip has checked the trailer. Require EOF.
	if _, err := r.ReadByte(); err == nil {
		return errors.New("unexpected data after metrics samples")
	} else if err != io.EOF {
		return err
	}
	if state.Version != stateVersion {
		return fmt.Errorf("unsupported metrics sample version %d", state.Version)
	}
	if state.NodeID != s.cfg.NodeID {
		return fmt.Errorf("metrics samples belong to node %q, expected %q", state.NodeID, s.cfg.NodeID)
	}
	for _, sample := range state.Samples {
		s.buffer.add(sample)
	}
	return nil
}
