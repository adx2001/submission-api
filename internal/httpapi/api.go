// Package httpapi exposes the submission store over HTTP.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"submission-api/internal/submission"
)

const (
	defaultPageSize = 10
	maxPageSize     = 100
	maxPage         = 1_000_000
	maxBodyBytes    = 1 << 20 // 1 MiB
)

// Publisher emits a submission event when a new record is stored.
// Implementations must be safe for concurrent use. A nil Publisher disables
// event publishing.
type Publisher interface {
	PublishSubmissionCreated(ctx context.Context, sub submission.Submission) error
}

// API implements the HTTP endpoints.
type API struct {
	store     *submission.Store
	logger    *slog.Logger
	publisher Publisher
}

// New returns an API backed by store. publisher may be nil.
func New(store *submission.Store, logger *slog.Logger, publisher Publisher) *API {
	return &API{store: store, logger: logger, publisher: publisher}
}

// Handler returns the HTTP router.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /submissions", a.createSubmission)
	mux.HandleFunc("GET /forms/{form_id}/submissions", a.listSubmissions)
	mux.HandleFunc("GET /healthz", a.health)
	return mux
}

type createSubmissionRequest struct {
	FormID         string          `json:"form_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Email          string          `json:"email"`
	Data           json.RawMessage `json:"data"`
}

type createSubmissionResponse struct {
	submission.Submission
	Created bool `json:"created"`
}

// createSubmission handles POST /submissions.
//
// A new submission returns 201. A repeated idempotency key returns 200 with the
// originally stored submission, so retries are safe.
func (a *API) createSubmission(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	var req createSubmissionRequest
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "", "request body must be at most 1 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, "", "request body must be a valid JSON object")
		return
	}
	// Reject trailing content after the first JSON value.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "", "request body must contain a single JSON object")
		return
	}

	in, err := submission.Validate(req.FormID, req.IdempotencyKey, req.Email, req.Data)
	if err != nil {
		var ve *submission.ValidationError
		if errors.As(err, &ve) {
			writeError(w, http.StatusBadRequest, ve.Field, ve.Message)
			return
		}
		a.internalError(w, "validate submission", err)
		return
	}

	sub, created, err := a.store.Create(r.Context(), in)
	if err != nil {
		a.internalError(w, "create submission", err)
		return
	}

	// Publish only for genuinely new submissions: duplicates must not be
	// counted twice by downstream consumers. The publish uses a context
	// detached from the request so a client disconnect does not cancel an
	// event for a row that is already committed, and a short deadline so a
	// slow broker cannot stall the request path.
	if created && a.publisher != nil {
		pubCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		err := a.publisher.PublishSubmissionCreated(pubCtx, sub)
		cancel()
		if err != nil {
			a.logger.Error("publish submission event", "submission_id", sub.ID, "err", err)
		}
	}

	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, createSubmissionResponse{Submission: sub, Created: created})
}

type listResponse struct {
	Submissions []submission.Submission `json:"submissions"`
	Page        int                     `json:"page"`
	PageSize    int                     `json:"page_size"`
	Total       int64                   `json:"total"`
}

// listSubmissions handles GET /forms/{form_id}/submissions.
func (a *API) listSubmissions(w http.ResponseWriter, r *http.Request) {
	formID := strings.TrimSpace(r.PathValue("form_id"))
	if formID == "" {
		writeError(w, http.StatusBadRequest, "form_id", "is required")
		return
	}

	page, pageSize, err := parsePagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "", err.Error())
		return
	}
	offset := (page - 1) * pageSize

	subs, total, err := a.store.List(r.Context(), formID, pageSize, offset)
	if err != nil {
		a.internalError(w, "list submissions", err)
		return
	}

	writeJSON(w, http.StatusOK, listResponse{
		Submissions: subs,
		Page:        page,
		PageSize:    pageSize,
		Total:       total,
	})
}

// health reports whether the service can reach the database.
func (a *API) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := a.store.Ping(ctx); err != nil {
		a.internalError(w, "health check", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func parsePagination(r *http.Request) (page, pageSize int, err error) {
	page, pageSize = 1, defaultPageSize

	if raw := r.URL.Query().Get("page"); raw != "" {
		page, err = strconv.Atoi(raw)
		if err != nil || page < 1 || page > maxPage {
			return 0, 0, fmt.Errorf("page must be an integer between 1 and %d", maxPage)
		}
	}
	if raw := r.URL.Query().Get("page_size"); raw != "" {
		pageSize, err = strconv.Atoi(raw)
		if err != nil || pageSize < 1 || pageSize > maxPageSize {
			return 0, 0, fmt.Errorf("page_size must be an integer between 1 and %d", maxPageSize)
		}
	}
	return page, pageSize, nil
}

func (a *API) internalError(w http.ResponseWriter, op string, err error) {
	a.logger.Error(op, "err", err)
	writeError(w, http.StatusInternalServerError, "", "internal server error")
}

type errorResponse struct {
	Error string `json:"error"`
	Field string `json:"field,omitempty"`
}

func writeError(w http.ResponseWriter, status int, field, message string) {
	writeJSON(w, status, errorResponse{Error: message, Field: field})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// The status line is already sent; log and move on.
		slog.Error("write response", "err", err)
	}
}
