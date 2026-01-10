package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type JSONRPCOptions struct {
	DaemonURL string
	Timeout   time.Duration
	Client    *http.Client
}

func SendSyncRequest(ctx context.Context, opts JSONRPCOptions) error {
	if strings.TrimSpace(opts.DaemonURL) == "" {
		return errors.New("history: daemon url is required")
	}
	client := opts.Client
	if client == nil {
		client = http.DefaultClient
	}
	base := strings.TrimRight(opts.DaemonURL, "/")
	rpcURL := base + "/api/v1/rpc"

	ctx = withOptionalTimeout(ctx, opts.Timeout)

	reqBody := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "sendSyncRequest",
	}
	b, _ := json.Marshal(reqBody)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rpcURL, bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("history: new jsonrpc request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("history: jsonrpc request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("history: jsonrpc status %d", resp.StatusCode)
	}

	var out struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out.Error != nil {
		return fmt.Errorf("history: sendSyncRequest: %s", out.Error.Message)
	}
	return nil
}
