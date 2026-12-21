package agentfleet

import (
	"strings"
	"testing"
)

func TestRedactAndValidateNoSecrets(t *testing.T) {
	secret := "mounted-client-secret"
	jwt := "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.signature"
	text := "clientSecret=" + secret + " Authorization=Bearer " + jwt
	redacted := Redact(text, []string{secret})
	if strings.Contains(redacted, secret) || strings.Contains(redacted, jwt) {
		t.Fatalf("redaction leaked credentials: %s", redacted)
	}
	if err := ValidateNoSecrets([]byte(`{"clientSecret":"mounted-client-secret"}`), []string{secret}); err == nil {
		t.Fatal("secret-bearing JSON passed publication")
	}
	if err := ValidateNoSecrets([]byte(`{"authorization":"Bearer `+jwt+`"}`), nil); err == nil {
		t.Fatal("JWT passed publication")
	}
	if err := ValidateNoSecrets([]byte(`{"messages":10,"bytes":1000}`), []string{secret}); err != nil {
		t.Fatalf("sanitized aggregate rejected: %v", err)
	}
}
