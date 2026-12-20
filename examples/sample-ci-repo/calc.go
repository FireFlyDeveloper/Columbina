package samplecirepo

import (
	"crypto/sha256"
	"encoding/hex"
	"math/big"
)

// Fibonacci returns the n-th Fibonacci number deterministically.
func Fibonacci(n int64) *big.Int {
	if n <= 0 {
		return big.NewInt(0)
	}
	if n == 1 {
		return big.NewInt(1)
	}
	a := big.NewInt(0)
	b := big.NewInt(1)
	for i := int64(2); i <= n; i++ {
		next := new(big.Int).Add(a, b)
		a = b
		b = next
	}
	return b
}

// DigestStrings returns a deterministic chained SHA-256 hex digest.
func DigestStrings(items []string) string {
	h := sha256.New()
	for _, s := range items {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// MovingAverage computes a deterministic window average over values.
func MovingAverage(values []float64, window int) []float64 {
	if window <= 0 || len(values) < window {
		return nil
	}
	out := make([]float64, 0, len(values)-window+1)
	var sum float64
	for i := range values {
		sum += values[i]
		if i >= window {
			sum -= values[i-window]
		}
		if i >= window-1 {
			out = append(out, sum/float64(window))
		}
	}
	return out
}
