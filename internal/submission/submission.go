// Package submission holds the submission domain model, validation rules, and
// PostgreSQL persistence.
package submission

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

// EmailPattern is duplicated in the submissions_email_valid CHECK constraint.
// Keep the two in sync: the application uses it to return a friendly 400, and
// the database uses it as the last line of defence.
var EmailPattern = regexp.MustCompile(`^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$`)

const (
	maxFormIDLength = 255
	maxKeyLength    = 255
	maxEmailLength  = 320
)

// Submission is a stored form submission.
type Submission struct {
	ID             int64           `json:"id"`
	FormID         string          `json:"form_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Email          string          `json:"email"`
	Data           json.RawMessage `json:"data"`
	CreatedAt      time.Time       `json:"created_at"`
}

// NewSubmission is a validated submission that has not been stored yet.
type NewSubmission struct {
	FormID         string
	IdempotencyKey string
	Email          string
	Data           json.RawMessage
}

// ValidationError describes invalid client input. Handlers map it to HTTP 400.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Message }

// Validate checks raw request values and returns normalized values.
func Validate(formID, idempotencyKey, email string, data json.RawMessage) (NewSubmission, error) {
	formID = strings.TrimSpace(formID)
	switch {
	case formID == "":
		return NewSubmission{}, &ValidationError{Field: "form_id", Message: "is required"}
	case len(formID) > maxFormIDLength:
		return NewSubmission{}, &ValidationError{Field: "form_id", Message: "must be at most 255 characters"}
	}

	idempotencyKey = strings.TrimSpace(idempotencyKey)
	switch {
	case idempotencyKey == "":
		return NewSubmission{}, &ValidationError{Field: "idempotency_key", Message: "is required"}
	case len(idempotencyKey) > maxKeyLength:
		return NewSubmission{}, &ValidationError{Field: "idempotency_key", Message: "must be at most 255 characters"}
	}

	email = strings.TrimSpace(email)
	switch {
	case email == "":
		return NewSubmission{}, &ValidationError{Field: "email", Message: "is required"}
	case len(email) > maxEmailLength || !EmailPattern.MatchString(email):
		return NewSubmission{}, &ValidationError{Field: "email", Message: "must be a valid email address"}
	}

	trimmed := bytes.TrimSpace(data)
	switch {
	case len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")):
		return NewSubmission{}, &ValidationError{Field: "data", Message: "is required"}
	case trimmed[0] != '{':
		return NewSubmission{}, &ValidationError{Field: "data", Message: "must be a JSON object"}
	}

	return NewSubmission{
		FormID:         formID,
		IdempotencyKey: idempotencyKey,
		Email:          email,
		Data:           trimmed,
	}, nil
}
