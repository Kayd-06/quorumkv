package main

import "testing"

func TestValidateFlags(t *testing.T) {
	if err := validateFlags(1, 50, 10, 1, 256, 0); err != nil {
		t.Fatalf("valid defaults rejected: %v", err)
	}
	for _, tc := range []struct {
		name                             string
		id                               uint64
		tick, elect, hb, qSize, inflight int
	}{
		{"zero id", 0, 50, 10, 1, 256, 0},
		{"zero tick", 1, 0, 10, 1, 256, 0},
		{"negative tick", 1, -10, 10, 1, 256, 0},
		{"zero election", 1, 50, 0, 1, 256, 0},
		{"zero heartbeat", 1, 50, 10, 0, 256, 0},
		{"hb >= election", 1, 50, 5, 5, 256, 0},
		{"negative queue", 1, 50, 10, 1, -1, 0},
		{"negative inflight", 1, 50, 10, 1, 256, -1},
	} {
		if err := validateFlags(tc.id, tc.tick, tc.elect, tc.hb, tc.qSize, tc.inflight); err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}
}
