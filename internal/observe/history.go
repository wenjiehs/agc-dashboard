package observe

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

func (s *Store) restoreJournal() {
	if s.journal == "" {
		return
	}
	file, err := os.Open(s.journal)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		s.log.Warn("could not read observation history", "error", err)
		return
	}
	defer file.Close()
	var previous []Change
	decoder := json.NewDecoder(io.LimitReader(file, 4<<20))
	if err := decoder.Decode(&previous); err != nil || len(previous) > historyLimit {
		s.log.Warn("could not decode observation history", "error", err)
		return
	}
	s.history = previous
	if len(previous) > 0 {
		s.append(Change{Time: s.started, Action: "gap"})
	}
}

func (s *Store) writeJournal(ctx context.Context) {
	ticker := time.NewTicker(6 * time.Second)
	defer ticker.Stop()
	var previous []Change
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
		}
		s.mu.RLock()
		current := append([]Change(nil), s.history...)
		s.mu.RUnlock()
		if changed(current, previous) {
			if err := persist(s.journal, current); err != nil {
				s.log.Warn("could not persist observation history", "error", err)
			} else {
				previous = current
			}
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func changed(current, previous []Change) bool {
	if len(current) != len(previous) {
		return true
	}
	for i := range current {
		if current[i] != previous[i] {
			return true
		}
	}
	return false
}

func persist(path string, history []Change) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".observations-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := json.NewEncoder(tmp).Encode(history); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
