// Command loadtest drives the Submission API with concurrent POST /submissions
// requests and verifies the resulting row count in PostgreSQL.
//
// By default it sends exactly 100,000 requests in two phases:
//  1. 80,000 unique submissions (one per key);
//  2. 20,000 duplicate requests that reuse the first 20,000 keys.
//
// Every run uses a unique form id and key prefix, so separate runs never
// interfere with each other. All traffic goes through the HTTP API; nothing is
// inserted directly into the database.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

type config struct {
	baseURL        string
	formID         string
	keyPrefix      string
	unique         int
	duplicates     int
	concurrency    int
	databaseURL    string
	requestTimeout time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "\nload test failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := parseConfig()
	if err != nil {
		return err
	}

	client := &http.Client{
		Timeout: cfg.requestTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.concurrency * 2,
			MaxIdleConnsPerHost: cfg.concurrency,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}
	defer client.CloseIdleConnections()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	printConfig(cfg)

	total := cfg.unique + cfg.duplicates
	var progress atomic.Int64
	progressDone := make(chan struct{})
	go reportProgress(&progress, int64(total), progressDone)

	start := time.Now()
	uniqueStats, uniqueDuration := runPhase(ctx, client, cfg, cfg.unique, &progress)
	duplicateStats, duplicateDuration := runPhase(ctx, client, cfg, cfg.duplicates, &progress)
	overallDuration := time.Since(start)
	close(progressDone)

	overall := combineStats(uniqueStats, duplicateStats)

	fmt.Println()
	printStats("Phase 1 - unique submissions", uniqueStats, uniqueDuration)
	printStats("Phase 2 - duplicate submissions", duplicateStats, duplicateDuration)
	printStats("Overall", overall, overallDuration)

	if ctx.Err() != nil {
		return fmt.Errorf("interrupted before completion: %w", ctx.Err())
	}

	stored, err := countStoredRows(cfg.databaseURL, cfg.formID)
	if err != nil {
		return fmt.Errorf("verify stored rows: %w", err)
	}

	if !printVerification(cfg, overall, stored) {
		return fmt.Errorf("verification failed")
	}
	return nil
}

func parseConfig() (config, error) {
	baseURL := flag.String("url", "http://localhost:8080", "base URL of the running API")
	formID := flag.String("form", "", "form_id to submit under (default: loadtest-<run id>)")
	unique := flag.Int("unique", 80000, "number of unique submissions to create")
	duplicates := flag.Int("duplicates", 20000, "duplicate requests reusing keys from the unique set")
	concurrency := flag.Int("concurrency", envInt("LOADTEST_CONCURRENCY", 50), "number of concurrent workers")
	databaseURL := flag.String("database-url", os.Getenv("DATABASE_URL"), "PostgreSQL URL used to verify stored rows")
	requestTimeout := flag.Duration("timeout", 30*time.Second, "per-request timeout")
	flag.Parse()

	runID := strconv.FormatInt(time.Now().UnixNano(), 36)

	cfg := config{
		baseURL:        strings.TrimSuffix(*baseURL, "/"),
		formID:         *formID,
		keyPrefix:      "lt-" + runID,
		unique:         *unique,
		duplicates:     *duplicates,
		concurrency:    *concurrency,
		databaseURL:    *databaseURL,
		requestTimeout: *requestTimeout,
	}
	if cfg.formID == "" {
		cfg.formID = "loadtest-" + runID
	}

	switch {
	case cfg.unique < 1:
		return config{}, fmt.Errorf("-unique must be at least 1")
	case cfg.duplicates < 0:
		return config{}, fmt.Errorf("-duplicates cannot be negative")
	case cfg.duplicates > cfg.unique:
		return config{}, fmt.Errorf("-duplicates cannot exceed -unique: duplicates reuse existing keys")
	case cfg.concurrency < 1:
		return config{}, fmt.Errorf("-concurrency must be at least 1")
	case cfg.databaseURL == "":
		return config{}, fmt.Errorf("a database URL is required for verification: set DATABASE_URL or pass -database-url")
	}
	return cfg, nil
}

func envInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return fallback
	}
	return n
}

// runPhase sends count requests (one per index) using a fixed pool of workers.
// Memory use is constant: requests are generated on demand rather than stored.
func runPhase(ctx context.Context, client *http.Client, cfg config, count int, progress *atomic.Int64) (*stats, time.Duration) {
	s := newStats()
	start := time.Now()

	var wg sync.WaitGroup
	for worker := 0; worker < cfg.concurrency; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := worker; i < count; i += cfg.concurrency {
				if ctx.Err() != nil {
					return
				}
				status, err := send(ctx, client, cfg, i)
				if err != nil {
					s.recordError(err)
				} else {
					s.recordStatus(status)
				}
				progress.Add(1)
			}
		}()
	}
	wg.Wait()

	return s, time.Since(start)
}

type payload struct {
	FormID         string `json:"form_id"`
	IdempotencyKey string `json:"idempotency_key"`
	Email          string `json:"email"`
	Data           struct {
		Seq int `json:"seq"`
	} `json:"data"`
}

func send(ctx context.Context, client *http.Client, cfg config, i int) (int, error) {
	var req payload
	req.FormID = cfg.formID
	req.IdempotencyKey = fmt.Sprintf("%s-%d", cfg.keyPrefix, i)
	req.Email = fmt.Sprintf("loadtest+%d@example.com", i)
	req.Data.Seq = i

	body, err := json.Marshal(&req)
	if err != nil {
		return 0, fmt.Errorf("marshal payload: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.baseURL+"/submissions", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(httpReq)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	// Drain the body so the connection can be reused.
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

type stats struct {
	attempted  atomic.Int64
	created    atomic.Int64
	duplicated atomic.Int64
	failed     atomic.Int64

	mu       sync.Mutex
	statuses map[int]int
	samples  []string
}

func newStats() *stats {
	return &stats{statuses: make(map[int]int)}
}

func (s *stats) recordStatus(code int) {
	s.attempted.Add(1)
	switch code {
	case http.StatusCreated:
		s.created.Add(1)
	case http.StatusOK:
		s.duplicated.Add(1)
	default:
		s.failed.Add(1)
		s.mu.Lock()
		s.statuses[code]++
		s.addSampleLocked(fmt.Sprintf("unexpected HTTP status %d", code))
		s.mu.Unlock()
	}
}

func (s *stats) recordError(err error) {
	s.attempted.Add(1)
	s.failed.Add(1)
	s.mu.Lock()
	s.addSampleLocked(err.Error())
	s.mu.Unlock()
}

func (s *stats) addSampleLocked(msg string) {
	if len(s.samples) < 5 {
		s.samples = append(s.samples, msg)
	}
}

func combineStats(parts ...*stats) *stats {
	s := newStats()
	for _, p := range parts {
		s.attempted.Add(p.attempted.Load())
		s.created.Add(p.created.Load())
		s.duplicated.Add(p.duplicated.Load())
		s.failed.Add(p.failed.Load())
		for code, n := range p.statuses {
			s.statuses[code] += n
		}
		for _, sample := range p.samples {
			s.addSampleLocked(sample)
		}
	}
	return s
}

func reportProgress(progress *atomic.Int64, total int64, done <-chan struct{}) {
	start := time.Now()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			n := progress.Load()
			elapsed := time.Since(start).Seconds()
			fmt.Printf("progress: %d/%d requests (%.0f req/s)\n", n, total, float64(n)/elapsed)
		}
	}
}

func printConfig(cfg config) {
	fmt.Println("Load test configuration")
	fmt.Printf("  target:          %s\n", cfg.baseURL)
	fmt.Printf("  form_id:         %s\n", cfg.formID)
	fmt.Printf("  concurrency:     %d\n", cfg.concurrency)
	fmt.Printf("  unique requests: %d\n", cfg.unique)
	fmt.Printf("  duplicate reqs:  %d\n", cfg.duplicates)
	fmt.Printf("  total requests:  %d\n", cfg.unique+cfg.duplicates)
	fmt.Println("\nRunning...")
}

func printStats(name string, s *stats, d time.Duration) {
	attempted := s.attempted.Load()
	rps := 0.0
	if d > 0 {
		rps = float64(attempted) / d.Seconds()
	}

	fmt.Printf("\n%s\n", name)
	fmt.Printf("  attempted:        %d\n", attempted)
	fmt.Printf("  created (201):    %d\n", s.created.Load())
	fmt.Printf("  duplicates (200): %d\n", s.duplicated.Load())
	fmt.Printf("  failures:         %d\n", s.failed.Load())
	fmt.Printf("  duration:         %s\n", d.Round(time.Millisecond))
	fmt.Printf("  throughput:       %.1f req/s\n", rps)

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.statuses) > 0 {
		fmt.Println("  unexpected statuses:")
		for code, n := range s.statuses {
			fmt.Printf("    %d: %d\n", code, n)
		}
	}
	for _, sample := range s.samples {
		fmt.Printf("  error sample:     %s\n", sample)
	}
}

func countStoredRows(databaseURL, formID string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return 0, fmt.Errorf("connect to database: %w", err)
	}
	defer conn.Close(context.Background())

	var count int
	if err := conn.QueryRow(ctx,
		`SELECT count(*) FROM submissions WHERE form_id = $1`, formID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count submissions: %w", err)
	}
	return count, nil
}

func printVerification(cfg config, overall *stats, stored int) bool {
	attempted := overall.attempted.Load()
	failures := overall.failed.Load()
	created := overall.created.Load()
	duplicated := overall.duplicated.Load()
	expectedTotal := int64(cfg.unique + cfg.duplicates)
	expectedUnique := int64(cfg.unique)
	expectedDuplicates := int64(cfg.duplicates)
	expectedStored := int64(cfg.unique)

	checks := []struct {
		name   string
		ok     bool
		detail string
	}{
		{"all requests completed", attempted == expectedTotal, fmt.Sprintf("%d/%d", attempted, expectedTotal)},
		{"no request failures", failures == 0, fmt.Sprintf("%d failures", failures)},
		{"unique submissions created", created == expectedUnique, fmt.Sprintf("%d/%d", created, expectedUnique)},
		{"duplicates recognised", duplicated == expectedDuplicates, fmt.Sprintf("%d/%d", duplicated, expectedDuplicates)},
		{"database holds one row per unique submission", int64(stored) == expectedStored, fmt.Sprintf("%d stored, %d expected", stored, expectedStored)},
	}

	fmt.Println("\nVerification")
	allOK := true
	for _, c := range checks {
		status := "PASS"
		if !c.ok {
			status = "FAIL"
			allOK = false
		}
		fmt.Printf("  [%s] %s (%s)\n", status, c.name, c.detail)
	}

	fmt.Println()
	if allOK {
		fmt.Printf("Result: PASS - stored rows for form %q: %d\n", cfg.formID, stored)
	} else {
		fmt.Printf("Result: FAIL - stored rows for form %q: %d\n", cfg.formID, stored)
	}
	return allOK
}
