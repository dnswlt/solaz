package solace

import (
	"testing"
	"time"
)

func TestFormatBytes(t *testing.T) {
	tests := []struct {
		input float64
		want  string
	}{
		{0, "0"},
		{500, "500"},
		{999999, "999999"},
		{1024 * 1024, "1.0M"},
		{1024 * 1024 * 1024, "1.0G"},
		{123.4, "123.4"},
	}

	for _, tt := range tests {
		got := formatBytes(tt.input)
		if got != tt.want {
			t.Errorf("formatBytes(%v) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

func TestFormatRate(t *testing.T) {
	tests := []struct {
		bytes   int64
		elapsed time.Duration
		want    string
	}{
		{0, time.Second, "0B/s"},
		{500, time.Second, "500B/s"},
		{1000, 2 * time.Second, "500B/s"},
		{1024, time.Second, "1.0KB/s"},
		{3 * 1024 * 1024, 2 * time.Second, "1.5MB/s"},
		{1024 * 1024 * 1024, time.Second, "1.0GB/s"},
		{1024, 0, "-"},
	}

	for _, tt := range tests {
		got := formatRate(tt.bytes, tt.elapsed)
		if got != tt.want {
			t.Errorf("formatRate(%d, %v) = %q, want %q", tt.bytes, tt.elapsed, got, tt.want)
		}
	}
}
