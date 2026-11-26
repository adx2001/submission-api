package submission

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists submissions in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by the given connection pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

const submissionColumns = `id, form_id, idempotency_key, email, data, created_at`

// Create stores a submission and reports whether a new row was inserted.
//
// If the idempotency key already exists, Create returns the existing row with
// created=false instead of inserting a duplicate.
//
// Correctness under concurrency comes from the UNIQUE constraint on
// idempotency_key: concurrent inserts of the same key serialize on the index,
// exactly one succeeds, and the rest take the ON CONFLICT branch. No
// application-level locking is involved.
func (s *Store) Create(ctx context.Context, in NewSubmission) (Submission, bool, error) {
	const query = `
		INSERT INTO submissions (form_id, idempotency_key, email, data)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING ` + submissionColumns

	sub, err := scanSubmission(s.pool.QueryRow(ctx, query,
		in.FormID, in.IdempotencyKey, in.Email, []byte(in.Data)))
	if err == nil {
		return sub, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Submission{}, false, fmt.Errorf("insert submission: %w", err)
	}

	// The key already exists; return the stored record.
	sub, err = s.getByIdempotencyKey(ctx, in.IdempotencyKey)
	if err != nil {
		return Submission{}, false, err
	}
	return sub, false, nil
}

func (s *Store) getByIdempotencyKey(ctx context.Context, key string) (Submission, error) {
	const query = `SELECT ` + submissionColumns + ` FROM submissions WHERE idempotency_key = $1`

	sub, err := scanSubmission(s.pool.QueryRow(ctx, query, key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Submission{}, fmt.Errorf("submission with idempotency key %q not found after conflict", key)
		}
		return Submission{}, fmt.Errorf("get submission by idempotency key: %w", err)
	}
	return sub, nil
}

// List returns one page of a form's submissions, newest first, along with the
// total number of submissions for that form.
func (s *Store) List(ctx context.Context, formID string, limit, offset int) ([]Submission, int64, error) {
	var total int64
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM submissions WHERE form_id = $1`, formID).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count submissions: %w", err)
	}

	const query = `
		SELECT ` + submissionColumns + `
		FROM submissions
		WHERE form_id = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3`

	rows, err := s.pool.Query(ctx, query, formID, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("list submissions: %w", err)
	}
	defer rows.Close()

	subs := make([]Submission, 0, limit)
	for rows.Next() {
		sub, err := scanSubmission(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan submission: %w", err)
		}
		subs = append(subs, sub)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate submissions: %w", err)
	}
	return subs, total, nil
}

// Ping checks database connectivity.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// scanSubmission reads the standard column list from a row or rows iterator.
func scanSubmission(row pgx.Row) (Submission, error) {
	var (
		sub  Submission
		data []byte
	)
	if err := row.Scan(&sub.ID, &sub.FormID, &sub.IdempotencyKey, &sub.Email, &data, &sub.CreatedAt); err != nil {
		return Submission{}, err
	}
	sub.Data = json.RawMessage(data)
	return sub, nil
}
