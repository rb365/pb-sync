// Package id creates UUID strings the Instant client accepts.
package id

import "github.com/google/uuid"

// New returns a lowercase UUID v4 string.
func New() string {
	return uuid.NewString()
}

// Valid reports whether s is a UUID the Instant client will accept.
func Valid(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil
}
