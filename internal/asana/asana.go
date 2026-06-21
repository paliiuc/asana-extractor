package asana

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

type Config struct {
	BaseURL       string
	Token         string
	PageLimit     int
	UserFields    string
	ProjectFields string
	RetryMax      int
	RetryWaitMin  time.Duration
	RetryWaitMax  time.Duration
}

type Client struct {
	http          *retryablehttp.Client
	baseURL       string
	token         string
	pageLimit     int
	userFields    string
	projectFields string
}

func New(cfg Config) *Client {
	rc := retryablehttp.NewClient()
	rc.RetryMax = cfg.RetryMax
	rc.RetryWaitMin = cfg.RetryWaitMin
	rc.RetryWaitMax = cfg.RetryWaitMax
	// Keep the default retry policy (retries 429 + 5xx) and default backoff
	// (honors the Retry-After header). Default Logger writes retry notices to stderr.
	return &Client{
		http:          rc,
		baseURL:       cfg.BaseURL,
		token:         cfg.Token,
		pageLimit:     cfg.PageLimit,
		userFields:    cfg.UserFields,
		projectFields: cfg.ProjectFields,
	}
}

type pageResponse struct {
	Data     []json.RawMessage `json:"data"`
	NextPage *struct {
		Offset string `json:"offset"`
	} `json:"next_page"`
}

func (c *Client) fetchAll(ctx context.Context, path string, query url.Values) ([]json.RawMessage, error) {
	if query == nil {
		query = url.Values{}
	}
	query.Set("limit", strconv.Itoa(c.pageLimit))

	var all []json.RawMessage
	for {
		full := c.baseURL + path + "?" + query.Encode()
		req, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, full, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)

		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("asana GET %s: status %d: %s", path, resp.StatusCode, string(body))
		}

		var p pageResponse
		if err := json.Unmarshal(body, &p); err != nil {
			return nil, fmt.Errorf("decode %s response: %w", path, err)
		}
		all = append(all, p.Data...)
		if p.NextPage == nil || p.NextPage.Offset == "" {
			break
		}
		query.Set("offset", p.NextPage.Offset)
	}
	return all, nil
}

func (c *Client) Workspaces(ctx context.Context) ([]json.RawMessage, error) {
	return c.fetchAll(ctx, "/workspaces", nil)
}

func (c *Client) Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error) {
	q := url.Values{}
	q.Set("workspace", workspaceGID)
	q.Set("opt_fields", c.userFields)
	return c.fetchAll(ctx, "/users", q)
}

func (c *Client) Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error) {
	q := url.Values{}
	q.Set("workspace", workspaceGID)
	q.Set("opt_fields", c.projectFields)
	return c.fetchAll(ctx, "/projects", q)
}
