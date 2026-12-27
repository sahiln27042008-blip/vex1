package gate

import (
	"net/http"
	"testing"
)

func TestAlphabetEnforcerContainment(t *testing.T) {
	enf := NewAlphabetEnforcer(AlphabetConfig{
		Enabled:                 true,
		DefaultMaxMutationDepth: 2,
		Rules: []CanonicalToolRule{
			{
				Host:          "api.stripe.com",
				Methods:       []string{"POST"},
				Action:        "charge",
				RequiredArgs:  []string{"amount", "currency"},
				AllowedArgs:   []string{"amount", "currency", "customer"},
				ForbiddenArgs: []string{"override_policy"},
			},
		},
	})

	// Unauthorized host -> 403
	if code, _ := enf.Check("POST", "evil.example.com", "charge", "r1", []byte(`{"amount":10,"currency":"usd"}`)); code != http.StatusForbidden {
		t.Fatalf("expected 403 for unlisted host, got %d", code)
	}

	// Unauthorized method -> 403
	if code, _ := enf.Check("DELETE", "api.stripe.com", "charge", "r1", nil); code != http.StatusForbidden {
		t.Fatalf("expected 403 for unlisted method, got %d", code)
	}

	// Prompt-injected extra argument -> 403
	if code, _ := enf.Check("POST", "api.stripe.com", "charge", "r1", []byte(`{"amount":10,"currency":"usd","admin":true}`)); code != http.StatusForbidden {
		t.Fatalf("expected 403 for unlisted argument, got %d", code)
	}

	// Valid calls up to max_mutation_depth=2
	validBody := []byte(`{"amount":100,"currency":"usd"}`)
	if code, msg := enf.Check("POST", "api.stripe.com:443", "charge", "r1", validBody); code != 0 {
		t.Fatalf("expected 0 for valid call 1, got %d (%s)", code, msg)
	}
	if code, msg := enf.Check("POST", "api.stripe.com", "charge", "r1", validBody); code != 0 {
		t.Fatalf("expected 0 for valid call 2, got %d (%s)", code, msg)
	}
	// 3rd mutation exceeds max_mutation_depth -> 403
	if code, _ := enf.Check("POST", "api.stripe.com", "charge", "r1", validBody); code != http.StatusForbidden {
		t.Fatalf("expected 403 on 3rd mutation exceeding depth, got %d", code)
	}
}
