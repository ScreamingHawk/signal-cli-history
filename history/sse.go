package history

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type SSEOptions struct {
	DaemonURL string
	Account   string
	Timeout   time.Duration
	Client    *http.Client
}

// SyncBySSE connects to a running signal-cli daemon and ingests events from
// its SSE stream (GET /api/v1/events). This can include sync sent messages
// with destination/group info, which `signal-cli receive` may not expose.
func SyncBySSE(ctx context.Context, store *Store, opts SSEOptions) (ReceiveResult, error) {
	if store == nil {
		return ReceiveResult{}, errors.New("history: store is nil")
	}
	if strings.TrimSpace(opts.DaemonURL) == "" {
		return ReceiveResult{}, errors.New("history: daemon url is required")
	}
	if strings.TrimSpace(opts.Account) == "" {
		return ReceiveResult{}, errors.New("history: account is required")
	}

	client := opts.Client
	if client == nil {
		client = http.DefaultClient
	}

	base := strings.TrimRight(opts.DaemonURL, "/")
	eventsURL := base + "/api/v1/events"

	ctx = withOptionalTimeout(ctx, opts.Timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, eventsURL, nil)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("history: new request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("history: connect sse: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return ReceiveResult{}, fmt.Errorf("history: sse status %d", resp.StatusCode)
	}

	res := ReceiveResult{}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)

	for scanner.Scan() {
		line := scanner.Text()
		line = strings.TrimRight(line, "\r\n")
		// We only care about the payload lines.
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "" {
			continue
		}
		res.Seen++
		inserted, err := parseAndInsertReceiveLine(ctx, store, opts.Account, payload)
		if err != nil {
			res.Errors++
			continue
		}
		if inserted {
			res.Inserted++
		}
	}

	if err := scanner.Err(); err != nil {
		// When using a timeout, the expected termination is context deadline exceeded.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return res, nil
		}
		return res, fmt.Errorf("history: read sse: %w", err)
	}

	// If the context deadline is reached after a clean scan, treat as success.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return res, nil
	}

	return res, nil
}

func withOptionalTimeout(ctx context.Context, d time.Duration) context.Context {
	if d <= 0 {
		return ctx
	}
	ctx2, _ := context.WithTimeout(ctx, d)
	return ctx2
}
