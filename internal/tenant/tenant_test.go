package tenant

import (
	"strings"
	"testing"
)

func TestValidateSlug(t *testing.T) {
	valid := []string{"a", "demo", "acme_west", "tenant1", "a" + strings.Repeat("b", 54)}
	for _, slug := range valid {
		if err := ValidateSlug(slug); err != nil {
			t.Errorf("ValidateSlug(%q) = %v, want nil", slug, err)
		}
	}

	invalid := []string{"", "Demo", "1demo", "demo-west", "demo space", "a" + strings.Repeat("b", 55)}
	for _, slug := range invalid {
		if err := ValidateSlug(slug); err == nil {
			t.Errorf("ValidateSlug(%q) = nil, want error", slug)
		}
	}
}

func TestSchemaName(t *testing.T) {
	schema, err := SchemaName("demo")
	if err != nil {
		t.Fatalf("SchemaName() error = %v", err)
	}
	if schema != "tenant_demo" {
		t.Fatalf("SchemaName() = %q, want tenant_demo", schema)
	}
	if _, err := SchemaName("Bad-Slug"); err == nil {
		t.Fatal("SchemaName(Bad-Slug) error = nil, want error")
	}
}
