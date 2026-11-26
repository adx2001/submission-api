package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"submission-api/internal/db"
	"submission-api/internal/httpapi"
	"submission-api/internal/submission"
)

// testEnv is a running API server backed by the test database.
type testEnv struct {
	server *httptest.Server
	pool   *pgxpool.Pool
}

// newTestEnv starts a test server without event publishing.
func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvWithPublisher(t, nil)
}

// newTestEnvWithPublisher connects to TEST_DATABASE_URL, applies migrations,
// clears the submissions table, and starts a test HTTP server that publishes
// to the given Publisher.
func newTestEnvWithPublisher(t *testing.T, publisher httpapi.Publisher) *testEnv {
	t.Helper()

	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set; skipping integration test")
	}

	ctx := context.Background()
	pool, err := db.Open(ctx, url, 5)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE submissions RESTART IDENTITY"); err != nil {
		t.Fatalf("truncate submissions: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httptest.NewServer(httpapi.New(submission.NewStore(pool), logger, publisher).Handler())
	t.Cleanup(server.Close)

	return &testEnv{server: server, pool: pool}
}

type submissionBody struct {
	FormID         string         `json:"form_id"`
	IdempotencyKey string         `json:"idempotency_key"`
	Email          string         `json:"email"`
	Data           map[string]any `json:"data"`
}

func (e *testEnv) postRaw(t *testing.T, body string) *http.Response {
	t.Helper()

	resp, err := http.Post(e.server.URL+"/submissions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /submissions: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func (e *testEnv) post(t *testing.T, body submissionBody) *http.Response {
	t.Helper()

	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	return e.postRaw(t, string(raw))
}

func (e *testEnv) storedCount(t *testing.T) int {
	t.Helper()

	var count int
	if err := e.pool.QueryRow(context.Background(), "SELECT count(*) FROM submissions").Scan(&count); err != nil {
		t.Fatalf("count submissions: %v", err)
	}
	return count
}

func TestCreateSubmissionIsIdempotent(t *testing.T) {
	env := newTestEnv(t)

	body := submissionBody{
		FormID:         "contact",
		IdempotencyKey: "key-1",
		Email:          "ada@example.com",
		Data:           map[string]any{"name": "Ada"},
	}

	resp := env.post(t, body)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("first POST status = %d, want 201", resp.StatusCode)
	}
	var first map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&first); err != nil {
		t.Fatalf("decode first response: %v", err)
	}
	if first["created"] != true {
		t.Errorf("first response created = %v, want true", first["created"])
	}

	// Same key, different payload: must return the original record.
	body.Email = "someone.else@example.com"
	resp = env.post(t, body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("duplicate POST status = %d, want 200", resp.StatusCode)
	}
	var second map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&second); err != nil {
		t.Fatalf("decode duplicate response: %v", err)
	}

	if second["created"] != false {
		t.Errorf("duplicate response created = %v, want false", second["created"])
	}
	if first["id"] != second["id"] {
		t.Errorf("duplicate id = %v, want %v", second["id"], first["id"])
	}
	if second["email"] != "ada@example.com" {
		t.Errorf("duplicate email = %v, want the originally stored ada@example.com", second["email"])
	}
	if got := env.storedCount(t); got != 1 {
		t.Errorf("stored rows = %d, want 1", got)
	}
}

// recordingPublisher captures the IDs it is asked to publish.
type recordingPublisher struct {
	mu  sync.Mutex
	ids []int64
}

func (p *recordingPublisher) PublishSubmissionCreated(_ context.Context, sub submission.Submission) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ids = append(p.ids, sub.ID)
	return nil
}

func (p *recordingPublisher) published() []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int64(nil), p.ids...)
}

func TestOnlyNewSubmissionsArePublished(t *testing.T) {
	publisher := &recordingPublisher{}
	env := newTestEnvWithPublisher(t, publisher)

	body := submissionBody{
		FormID:         "contact",
		IdempotencyKey: "pub-1",
		Email:          "ada@example.com",
		Data:           map[string]any{"a": 1},
	}

	if resp := env.post(t, body); resp.StatusCode != http.StatusCreated {
		t.Fatalf("first POST status = %d, want 201", resp.StatusCode)
	}
	if resp := env.post(t, body); resp.StatusCode != http.StatusOK {
		t.Fatalf("duplicate POST status = %d, want 200", resp.StatusCode)
	}

	published := publisher.published()
	if len(published) != 1 {
		t.Fatalf("published events = %d, want exactly 1", len(published))
	}
	if published[0] != 1 {
		t.Errorf("published submission id = %d, want 1", published[0])
	}
}

// TestConcurrentSameKeyCreatesOneRow is the core idempotency test: many
// simultaneous requests share one key and exactly one row must survive.
func TestConcurrentSameKeyCreatesOneRow(t *testing.T) {
	env := newTestEnv(t)

	const requests = 50

	payload, err := json.Marshal(submissionBody{
		FormID:         "contact",
		IdempotencyKey: "shared-key",
		Email:          "ada@example.com",
		Data:           map[string]any{"name": "Ada"},
	})
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		created  int
		replayed int
		failures []string
	)

	start := make(chan struct{})
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // release all goroutines at once to maximize contention

			resp, err := http.Post(env.server.URL+"/submissions", "application/json", bytes.NewReader(payload))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, err.Error())
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)

			switch resp.StatusCode {
			case http.StatusCreated:
				created++
			case http.StatusOK:
				replayed++
			default:
				failures = append(failures, fmt.Sprintf("unexpected status %d", resp.StatusCode))
			}
		}()
	}

	close(start)
	wg.Wait()

	if len(failures) > 0 {
		t.Fatalf("unexpected responses: %v", failures)
	}
	if created != 1 {
		t.Errorf("created responses = %d, want exactly 1", created)
	}
	if replayed != requests-1 {
		t.Errorf("replayed responses = %d, want %d", replayed, requests-1)
	}
	if got := env.storedCount(t); got != 1 {
		t.Errorf("stored rows = %d, want 1", got)
	}
}

func TestCreateSubmissionValidation(t *testing.T) {
	env := newTestEnv(t)

	tests := []struct {
		name string
		body submissionBody
	}{
		{
			name: "invalid email",
			body: submissionBody{FormID: "contact", IdempotencyKey: "k1", Email: "not-an-email", Data: map[string]any{}},
		},
		{
			name: "missing form_id",
			body: submissionBody{IdempotencyKey: "k2", Email: "a@b.co", Data: map[string]any{}},
		},
		{
			name: "missing idempotency_key",
			body: submissionBody{FormID: "contact", Email: "a@b.co", Data: map[string]any{}},
		},
		{
			name: "missing data",
			body: submissionBody{FormID: "contact", IdempotencyKey: "k3", Email: "a@b.co"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := env.post(t, tt.body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", resp.StatusCode)
			}
		})
	}

	t.Run("data is an array", func(t *testing.T) {
		resp := env.postRaw(t, `{"form_id":"f","idempotency_key":"k4","email":"a@b.co","data":[1,2]}`)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("malformed JSON", func(t *testing.T) {
		resp := env.postRaw(t, `{"form_id":`)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("trailing JSON", func(t *testing.T) {
		resp := env.postRaw(t, `{"form_id":"f","idempotency_key":"k5","email":"a@b.co","data":{}}{}`)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", resp.StatusCode)
		}
	})

	if got := env.storedCount(t); got != 0 {
		t.Errorf("stored rows after invalid requests = %d, want 0", got)
	}
}

type listResponse struct {
	Submissions []map[string]any `json:"submissions"`
	Page        int              `json:"page"`
	PageSize    int              `json:"page_size"`
	Total       int64            `json:"total"`
}

func (e *testEnv) list(t *testing.T, formID, query string) (listResponse, *http.Response) {
	t.Helper()

	resp, err := http.Get(e.server.URL + "/forms/" + formID + "/submissions" + query)
	if err != nil {
		t.Fatalf("GET submissions: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })

	var body listResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode list response: %v", err)
		}
	}
	return body, resp
}

func TestListSubmissionsPagination(t *testing.T) {
	env := newTestEnv(t)

	const total = 25
	for i := 1; i <= total; i++ {
		body := submissionBody{
			FormID:         "survey",
			IdempotencyKey: fmt.Sprintf("key-%02d", i),
			Email:          "user@example.com",
			Data:           map[string]any{"n": i},
		}
		if resp := env.post(t, body); resp.StatusCode != http.StatusCreated {
			t.Fatalf("seed %d: status = %d, want 201", i, resp.StatusCode)
		}
	}

	t.Run("default page size is 10", func(t *testing.T) {
		page, resp := env.list(t, "survey", "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if len(page.Submissions) != 10 {
			t.Errorf("items = %d, want 10", len(page.Submissions))
		}
		if page.Page != 1 || page.PageSize != 10 || page.Total != total {
			t.Errorf("page=%d page_size=%d total=%d, want 1/10/%d",
				page.Page, page.PageSize, page.Total, total)
		}
		// Newest first: ids 25 down to 16.
		if got := page.Submissions[0]["id"]; got != float64(25) {
			t.Errorf("first id = %v, want 25", got)
		}
		if got := page.Submissions[9]["id"]; got != float64(16) {
			t.Errorf("last id = %v, want 16", got)
		}
	})

	t.Run("last page is partial", func(t *testing.T) {
		page, _ := env.list(t, "survey", "?page=3")
		if len(page.Submissions) != 5 {
			t.Errorf("items = %d, want 5", len(page.Submissions))
		}
	})

	t.Run("custom page size", func(t *testing.T) {
		page, _ := env.list(t, "survey", "?page=2&page_size=5")
		if len(page.Submissions) != 5 || page.PageSize != 5 {
			t.Errorf("items=%d page_size=%d, want 5/5", len(page.Submissions), page.PageSize)
		}
		if got := page.Submissions[0]["id"]; got != float64(20) {
			t.Errorf("first id = %v, want 20", got)
		}
	})

	t.Run("page beyond the end is empty", func(t *testing.T) {
		page, resp := env.list(t, "survey", "?page=99")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if len(page.Submissions) != 0 {
			t.Errorf("items = %d, want 0", len(page.Submissions))
		}
	})

	t.Run("unknown form returns an empty array", func(t *testing.T) {
		page, resp := env.list(t, "unknown", "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if page.Submissions == nil || len(page.Submissions) != 0 {
			t.Errorf("submissions = %v, want an empty array", page.Submissions)
		}
	})

	t.Run("invalid pagination is rejected", func(t *testing.T) {
		for _, query := range []string{"?page=0", "?page=abc", "?page_size=0", "?page_size=101"} {
			if _, resp := env.list(t, "survey", query); resp.StatusCode != http.StatusBadRequest {
				t.Errorf("%s: status = %d, want 400", query, resp.StatusCode)
			}
		}
	})
}
