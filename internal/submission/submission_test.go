package submission

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	object := json.RawMessage(`{"name":"Ada"}`)

	tests := []struct {
		name    string
		formID  string
		key     string
		email   string
		data    json.RawMessage
		wantErr string // validation field; empty means valid
	}{
		{name: "valid", formID: "contact", key: "key-1", email: "ada@example.com", data: object},
		{name: "trims whitespace", formID: " contact ", key: " key-1 ", email: " ada@example.com ", data: object},
		{name: "missing form_id", formID: "   ", key: "k", email: "a@b.co", data: object, wantErr: "form_id"},
		{name: "form_id too long", formID: strings.Repeat("a", 256), key: "k", email: "a@b.co", data: object, wantErr: "form_id"},
		{name: "missing idempotency_key", formID: "f", key: "", email: "a@b.co", data: object, wantErr: "idempotency_key"},
		{name: "idempotency_key too long", formID: "f", key: strings.Repeat("k", 256), email: "a@b.co", data: object, wantErr: "idempotency_key"},
		{name: "missing email", formID: "f", key: "k", email: "", data: object, wantErr: "email"},
		{name: "email without TLD", formID: "f", key: "k", email: "a@b", data: object, wantErr: "email"},
		{name: "email without domain", formID: "f", key: "k", email: "a@", data: object, wantErr: "email"},
		{name: "email with display name", formID: "f", key: "k", email: "Ada <ada@example.com>", data: object, wantErr: "email"},
		{name: "missing data", formID: "f", key: "k", email: "a@b.co", data: nil, wantErr: "data"},
		{name: "null data", formID: "f", key: "k", email: "a@b.co", data: json.RawMessage(`null`), wantErr: "data"},
		{name: "array data", formID: "f", key: "k", email: "a@b.co", data: json.RawMessage(`[1,2]`), wantErr: "data"},
		{name: "string data", formID: "f", key: "k", email: "a@b.co", data: json.RawMessage(`"text"`), wantErr: "data"},
		{name: "nested object data", formID: "f", key: "k", email: "a@b.co", data: json.RawMessage(`{"a":{"b":1}}`)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Validate(tt.formID, tt.key, tt.email, tt.data)

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v, want nil", err)
				}
				if got.FormID != strings.TrimSpace(tt.formID) {
					t.Errorf("FormID = %q, want trimmed %q", got.FormID, strings.TrimSpace(tt.formID))
				}
				if got.Email != strings.TrimSpace(tt.email) {
					t.Errorf("Email = %q, want trimmed %q", got.Email, strings.TrimSpace(tt.email))
				}
				return
			}

			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("Validate() error = %v, want *ValidationError", err)
			}
			if ve.Field != tt.wantErr {
				t.Fatalf("validation field = %q, want %q", ve.Field, tt.wantErr)
			}
		})
	}
}
