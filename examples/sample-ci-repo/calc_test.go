package samplecirepo

import (
	"math"
	"testing"
)

func TestFibonacci(t *testing.T) {
	cases := []struct {
		n    int64
		want string
	}{
		{0, "0"},
		{1, "1"},
		{2, "1"},
		{10, "55"},
		{50, "12586269025"},
		{100, "354224848179261915075"},
	}
	for _, tc := range cases {
		got := Fibonacci(tc.n).String()
		if got != tc.want {
			t.Fatalf("Fibonacci(%d) = %s, want %s", tc.n, got, tc.want)
		}
	}
}

func TestDigestStringsDeterministic(t *testing.T) {
	items := []string{"columbina", "lan", "consent", "compute"}
	d1 := DigestStrings(items)
	d2 := DigestStrings(items)
	if d1 != d2 {
		t.Fatalf("digest mismatch: %s vs %s", d1, d2)
	}
	if len(d1) != 64 {
		t.Fatalf("expected 64 hex chars, got %d", len(d1))
	}
}

func TestMovingAverage(t *testing.T) {
	got := MovingAverage([]float64{1, 2, 3, 4, 5}, 3)
	want := []float64{2, 3, 4}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if math.Abs(got[i]-want[i]) > 1e-9 {
			t.Fatalf("got[%d] = %f, want %f", i, got[i], want[i])
		}
	}
}
