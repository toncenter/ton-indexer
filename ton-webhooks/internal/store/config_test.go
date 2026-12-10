package store

import (
	"errors"
	"strings"
	"testing"
)

func TestDescriptionLength(t *testing.T) {
	for _, c := range []struct {
		description string
		ok          bool
	}{
		{"", true},
		{strings.Repeat("я", MaxDescriptionLength), true},
		{strings.Repeat("a", MaxDescriptionLength+1), false},
	} {
		config := SubscriptionConfig{URL: "https://example.com/hook", Description: c.description}
		err := validateConfig(&config)
		if c.ok && err != nil || !c.ok && !errors.Is(err, ErrInvalid) {
			t.Fatalf("%d characters: %v", len([]rune(c.description)), err)
		}
	}
}
