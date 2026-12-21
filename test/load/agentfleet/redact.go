package agentfleet

import (
	"errors"
	"regexp"
	"strings"
)

var (
	jwtPattern       = regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
	secretKeyPattern = regexp.MustCompile(`(?i)["']?(clientSecret|client_secret|registrationToken|bootstrapToken|authorization|cookie|vault)["']?\s*[:=]`)
)

// Redact removes configured credentials and compact JWTs from log text.
func Redact(text string, secrets []string) string {
	out := text
	for _, secret := range secrets {
		if secret != "" {
			out = strings.ReplaceAll(out, secret, "[REDACTED]")
		}
	}
	return jwtPattern.ReplaceAllString(out, "[REDACTED-JWT]")
}

// ValidateNoSecrets fails closed before an artifact is published. It rejects
// secret-shaped fields even when their values have already been redacted.
func ValidateNoSecrets(raw []byte, secrets []string) error {
	text := string(raw)
	for _, secret := range secrets {
		if secret != "" && strings.Contains(text, secret) {
			return errors.New("agentfleet: configured secret detected in artifact")
		}
	}
	if jwtPattern.MatchString(text) {
		return errors.New("agentfleet: JWT detected in artifact")
	}
	if secretKeyPattern.MatchString(text) {
		return errors.New("agentfleet: secret-bearing field detected in artifact")
	}
	return nil
}
