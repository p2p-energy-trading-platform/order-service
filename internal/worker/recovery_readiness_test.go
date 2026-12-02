package worker

import "testing"

func TestPartitionOffsetsCaughtUp(t *testing.T) {
	tests := []struct {
		name      string
		committed int64
		latest    int64
		want      bool
	}{
		{"same offsets", 10, 10, true},
		{"committed beyond latest", 12, 10, true},
		{"consumer behind", 9, 10, false},
		{"no committed offset and empty partition", -1, 0, true},
		{"no committed offset with records", -1, 1, false},
		{"zero committed offset with records", 0, 1, false},
		{"negative committed offset with records", -1, 5, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := partitionOffsetsCaughtUp(tt.committed, tt.latest); got != tt.want {
				t.Fatalf(
					"partitionOffsetsCaughtUp(%d, %d) = %v, want %v",
					tt.committed, tt.latest, got, tt.want,
				)
			}
		})
	}
}
