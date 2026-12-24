package client

import (
	"bufio"
	"bytes"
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
)

const (
	tokenHeader           = "x-provisioning-token"
	defaultTimeout        = 30 * time.Second
	maxResponseBytes      = 1 << 20
	rateLimitMaxWait      = 60 * time.Second
	rateLimitFallbackWait = 5 * time.Second
)

type Client struct {
	baseURL string
	token   string
	version string
	http    *http.Client
	log     *slog.Logger
}

func New(baseURL, token, version string, log *slog.Logger) *Client {
	return &Client{
		baseURL: baseURL,
		token:   token,
		version: version,
		http:    &http.Client{Timeout: defaultTimeout},
		log:     log,
	}
}

func (c *Client) StreamSpec(ctx context.Context, out chan<- *AgentSpec) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/spec/stream", nil)
	if err != nil {
		return err
	}
	req.Header.Set(tokenHeader, c.token)
	req.Header.Set("Accept", "text/event-stream")

	streamHTTP := &http.Client{Timeout: 0}
	resp, err := streamHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &HTTPError{Status: resp.StatusCode, Body: string(snippet)}
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxResponseBytes)
	var event, data string
	flush := func() {
		if event == "spec" && data != "" {
			var spec AgentSpec
			if err := json.Unmarshal([]byte(data), &spec); err == nil {
				select {
				case out <- &spec:
				case <-ctx.Done():
				}
			} else {
				c.log.Warn("invalid spec payload in SSE", "err", err)
			}
		}
		event, data = "", ""
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			flush()
			continue
		}
		switch {
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		case strings.HasPrefix(line, ":"):
		}
	}
	return scanner.Err()
}

func (c *Client) PostStatus(ctx context.Context, status *AgentStatus) error {
	if status.AgentVersion == "" {
		status.AgentVersion = c.version
	}
	if err := c.do(ctx, http.MethodPost, "/status", status, nil); err != nil {
		return fmt.Errorf("post status: %w", err)
	}
	c.log.Debug("status reported",
		"generation", status.ObservedGeneration,
		"lifecycle", status.Lifecycle.ObservedState,
		"disks", len(status.Disks),
		"uptime_sec", status.UptimeSec,
	)
	return nil
}

func (c *Client) Heartbeat(ctx context.Context) error {
	if err := c.do(ctx, http.MethodPut, "/heartbeat", nil, nil); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	c.log.Debug("heartbeat sent")
	return nil
}

func (c *Client) CheckpointURL(ctx context.Context, archive CheckpointRequest) (*CheckpointUpload, error) {
	var resp CheckpointUpload
	if err := c.do(ctx, http.MethodPost, "/state/checkpoint-url", archive, &resp); err != nil {
		return nil, fmt.Errorf("checkpoint url: %w", err)
	}
	if resp.Key == "" || resp.UploadURL == "" {
		return nil, errors.New("checkpoint url: empty key or upload_url in response")
	}
	return &resp, nil
}

func (c *Client) CommitCheckpoint(ctx context.Context, commit CheckpointCommit) error {
	if err := c.do(ctx, http.MethodPost, "/state/checkpoints", commit, nil); err != nil {
		return fmt.Errorf("commit checkpoint: %w", err)
	}
	return nil
}

func IsGone(err error) bool {
	return hasStatus(err, http.StatusGone)
}

func IsConflict(err error) bool {
	return hasStatus(err, http.StatusConflict)
}

func IsBadRequest(err error) bool {
	return hasStatus(err, http.StatusBadRequest)
}

func hasStatus(err error, status int) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.Status == status
}

func (c *Client) GetStorageCredentials(ctx context.Context, driveID string) (*StorageCredentials, error) {
	var resp StorageCredentials
	if err := c.do(ctx, http.MethodPost, "/storage/credentials", StorageCredentialsRequest{DriveID: driveID, AcceptsSessionToken: true}, &resp); err != nil {
		return nil, fmt.Errorf("get storage credentials: %w", err)
	}
	if resp.AccessKey == "" || resp.SecretKey == "" || resp.Endpoint == "" {
		return nil, errors.New("get storage credentials: incomplete key in response")
	}
	if resp.SessionToken != "" && resp.ExpiresAt == nil {
		return nil, errors.New("get storage credentials: temporary key without an expiry")
	}
	return &resp, nil
}

func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	var buf []byte
	if body != nil {
		var err error
		buf, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal body: %w", err)
		}
	}

	send := func() (*http.Response, error) {
		var reader io.Reader
		if buf != nil {
			reader = bytes.NewReader(buf)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
		if err != nil {
			return nil, err
		}
		req.Header.Set(tokenHeader, c.token)
		req.Header.Set("Accept", "application/json")
		if buf != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		return c.http.Do(req)
	}

	resp, err := send()
	if err != nil {
		return err
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		wait := parseRetryAfter(resp.Header.Get("Retry-After"))
		resp.Body.Close()
		c.log.Warn("rate limited by backend", "path", path, "wait", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		resp, err = send()
		if err != nil {
			return err
		}
	}

	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &HTTPError{Status: resp.StatusCode, Body: string(snippet)}
	}

	if out == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}
	var env struct {
		Status string          `json:"status"`
		Data   json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return json.Unmarshal(raw, out)
	}
	if len(env.Data) == 0 {
		return json.Unmarshal(raw, out)
	}
	return json.Unmarshal(env.Data, out)
}

func parseRetryAfter(h string) time.Duration {
	if h == "" {
		return rateLimitFallbackWait
	}
	if secs, err := strconv.Atoi(h); err == nil && secs > 0 {
		d := time.Duration(secs) * time.Second
		if d > rateLimitMaxWait {
			return rateLimitMaxWait
		}
		return d
	}
	if t, err := http.ParseTime(h); err == nil {
		d := time.Until(t)
		if d <= 0 {
			return rateLimitFallbackWait
		}
		if d > rateLimitMaxWait {
			return rateLimitMaxWait
		}
		return d
	}
	return rateLimitFallbackWait
}

type HTTPError struct {
	Status int
	Body   string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("http %d: %s", e.Status, e.Body)
}
