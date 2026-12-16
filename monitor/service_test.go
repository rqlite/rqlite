package monitor

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestServiceConfigAndRegistration(t *testing.T) {
	for _, cfg := range []Config{{Interval: -1}, {Capacity: -1}, {MaxAge: -1}} {
		if _, err := NewService(cfg); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}
	s, err := NewService(Config{NodeID: "node-2"})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.NodeID(); got != "node-2" {
		t.Fatalf("got node ID %q, want node-2", got)
	}
	if got := s.Interval(); got != DefaultInterval {
		t.Fatalf("got default interval %s, want %s", got, DefaultInterval)
	}
	stats := func() (map[string]any, error) { return nil, nil }
	if err := s.Register("", stats); err == nil {
		t.Error("accepted empty source name")
	}
	if err := s.Register("stats", nil); err == nil {
		t.Error("accepted nil callback")
	}
	if err := s.Register("stats", stats); err != nil {
		t.Fatal(err)
	}
	if err := s.Register("stats", stats); err == nil {
		t.Error("accepted duplicate source")
	}
}

func TestServiceCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewService(Config{})
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		if err := s.Register("counter", func() (map[string]any, error) {
			calls++
			return map[string]any{"value": calls}, nil
		}); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		first, ok := s.AtOrBefore(start)
		if !ok || !first.Timestamp.Equal(start) || first.Values["counter"]["value"] != 1 || len(first.Errors) != 0 {
			t.Fatalf("unexpected startup sample: %+v, found %v", first, ok)
		}
		if err := s.Register("flaky", func() (map[string]any, error) {
			if calls == 2 {
				return nil, errors.New("unavailable")
			}
			return map[string]any{"ok": true}, nil
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		all := s.All()
		if len(all) != 3 {
			t.Fatalf("got %d samples after 20 seconds, want 3", len(all))
		}
		for i, sample := range all {
			want := start.Add(time.Duration(i) * 10 * time.Second)
			if !sample.Timestamp.Equal(want) || sample.Values["counter"]["value"] != i+1 {
				t.Errorf("unexpected sample at index %d: %+v", i, sample)
			}
		}
		if _, ok := all[1].Values["flaky"]; ok || all[1].Errors["flaky"] != "unavailable" {
			t.Errorf("failed source was not recorded: %+v", all[1])
		}
		if all[2].Values["flaky"]["ok"] != true || len(all[2].Errors) != 0 {
			t.Errorf("recovered source was not recorded: %+v", all[2])
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(15*time.Minute + time.Nanosecond)
		if calls != 3 || len(s.Store().All()) != 0 {
			t.Error("expected collection to stop and retained samples to expire")
		}
	})
}

func TestServiceBlockedSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewService(Config{Interval: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		if got := s.Interval(); got != time.Second {
			t.Fatalf("got collection interval %s, want 1s", got)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		if err := s.Register("slow", func() (map[string]any, error) {
			calls++
			if calls == 2 {
				close(entered)
				<-release
			}
			return map[string]any{"pass": calls}, nil
		}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		<-entered
		started := time.Now()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if calls != 2 {
			t.Errorf("got %d calls with second pass still running", calls)
		}
		if err := s.Run(ctx); err == nil {
			t.Error("accepted overlapping Run")
		}
		if got := s.Store().All(); len(got) != 1 || got[0].Values["slow"]["pass"] != 1 {
			t.Errorf("history during blocked pass: %+v", got)
		}
		if err := s.Register("late", func() (map[string]any, error) { return nil, nil }); err != nil {
			t.Error(err)
		}
		cancel()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		all := s.All()
		if len(all) != 2 || !all[1].Timestamp.Equal(started) || all[1].Values["slow"]["pass"] != 2 {
			t.Fatalf("in-progress pass did not finish with its start time: %+v", all)
		}
		if _, ok := all[1].Values["late"]; ok {
			t.Fatal("new source appeared partway through a pass")
		}
	})
}
