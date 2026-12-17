package tenant

import (
	"fmt"
	"regexp"
)

var slugPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,54}$`)

// ValidateSlug checks the tenant slug contract shared by provisioning and routing.
func ValidateSlug(slug string) error {
	if !slugPattern.MatchString(slug) {
		return fmt.Errorf("invalid tenant slug %q: must match ^[a-z][a-z0-9_]{0,54}$", slug)
	}
	return nil
}

// SchemaName returns the PostgreSQL schema for a validated tenant slug.
func SchemaName(slug string) (string, error) {
	if err := ValidateSlug(slug); err != nil {
		return "", err
	}
	return "tenant_" + slug, nil
}
