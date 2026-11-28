package solace

import (
	"maps"
	"testing"
)

func TestCollapseTopics(t *testing.T) {
	// one returns stats for a single observed topic with n messages of 10 bytes.
	one := func(n int) *topicStats { return &topicStats{Count: n, TotalSize: int64(10 * n), Topics: 1} }
	tests := []struct {
		name      string
		in        map[string]*topicStats
		maxFanout int
		want      map[string]topicStats
	}{
		{
			name:      "below threshold",
			in:        map[string]*topicStats{"a/x": one(1), "a/y": one(2)},
			maxFanout: 2,
			want:      map[string]topicStats{"a/x": {1, 10, 1}, "a/y": {2, 20, 1}},
		},
		{
			name: "ids at different depths per branch",
			in: map[string]*topicStats{
				"orders/eu/1": one(1), "orders/eu/2": one(1), "orders/eu/3": one(1), "orders/eu/4": one(1),
				"prices/1": one(1), "prices/2": one(1), "prices/3": one(1), "prices/4": one(1),
				"status/eu": one(1), "status/us": one(1),
			},
			maxFanout: 3,
			want: map[string]topicStats{
				"orders/eu/*": {4, 40, 4},
				"prices/*":    {4, 40, 4},
				"status/eu":   {1, 10, 1},
				"status/us":   {1, 10, 1},
			},
		},
		{
			name: "nested high fanout found after merge",
			in: map[string]*topicStats{
				"o/1/items/a": one(1), "o/2/items/b": one(1), "o/3/items/c": one(1),
			},
			maxFanout: 2,
			want:      map[string]topicStats{"o/*/items/*": {3, 30, 3}},
		},
		{
			name: "merged subtrees keep distinct suffixes",
			in: map[string]*topicStats{
				"o/1/status": one(1), "o/2/status": one(2), "o/3/fill": one(4),
			},
			maxFanout: 2,
			want: map[string]topicStats{
				"o/*/status": {3, 30, 2},
				"o/*/fill":   {4, 40, 1},
			},
		},
		{
			name:      "topic ending at inner level",
			in:        map[string]*topicStats{"a/b": one(1), "a/b/c": one(2)},
			maxFanout: 1,
			want:      map[string]topicStats{"a/b": {1, 10, 1}, "a/b/c": {2, 20, 1}},
		},
		{
			name:      "leading slash",
			in:        map[string]*topicStats{"/a/1": one(1), "/a/2": one(1)},
			maxFanout: 1,
			want:      map[string]topicStats{"/a/*": {2, 20, 2}},
		},
		{
			name:      "first level collapses",
			in:        map[string]*topicStats{"x/q": one(1), "y/q": one(1)},
			maxFanout: 1,
			want:      map[string]topicStats{"*/q": {2, 20, 2}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := map[string]topicStats{}
			for k, v := range tt.in {
				before[k] = *v
			}
			got := map[string]topicStats{}
			for k, v := range collapseTopics(tt.in, tt.maxFanout) {
				got[k] = *v
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("collapseTopics() = %v, want %v", got, tt.want)
			}
			for k, v := range tt.in {
				if *v != before[k] {
					t.Errorf("input %q mutated: %v, was %v", k, *v, before[k])
				}
			}
		})
	}
}
