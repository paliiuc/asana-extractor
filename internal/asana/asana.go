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

// APIError is returned by fetchOne (and fetchAll) when the server responds with a non-200 status.
// Callers can use errors.As to inspect the status code (e.g. to detect 404).
type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("asana: status %d: %s", e.StatusCode, e.Body)
}

// Limiter is an optional hook called around every HTTP attempt.
// Wait is called before the attempt; Observe is called after (only when a response is received).
// Implementations must be safe for concurrent use.
type Limiter interface {
	Wait(ctx context.Context) error
	Observe(resp *http.Response)
}

type gateRoundTripper struct {
	next    http.RoundTripper
	limiter Limiter
}

func (g *gateRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := g.limiter.Wait(req.Context()); err != nil {
		return nil, err
	}
	resp, err := g.next.RoundTrip(req)
	if resp != nil {
		g.limiter.Observe(resp)
	}
	return resp, err
}

type Config struct {
	BaseURL       string
	Token         string
	PageLimit     int
	UserFields    string
	ProjectFields string
	RetryMax      int
	RetryWaitMin  time.Duration
	RetryWaitMax  time.Duration
	// Limiter is optional. When non-nil, every HTTP attempt (including retries)
	// calls Wait before the request and Observe after. A nil Limiter leaves the
	// transport unchanged (phases 1/2 behaviour is unaffected).
	Limiter Limiter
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
	if cfg.Limiter != nil {
		base := rc.HTTPClient.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		rc.HTTPClient.Transport = &gateRoundTripper{next: base, limiter: cfg.Limiter}
	}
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

// doGet builds a retryablehttp GET request for fullURL, sets the Authorization header,
// executes it, reads and closes the body, and returns the body bytes.
// On a non-200 response it returns *APIError.
func (c *Client) doGet(ctx context.Context, fullURL string) ([]byte, error) {
	req, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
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
		return nil, &APIError{StatusCode: resp.StatusCode, Body: string(body)}
	}
	return body, nil
}

func (c *Client) fetchAll(ctx context.Context, path string, query url.Values) ([]json.RawMessage, error) {
	if query == nil {
		query = url.Values{}
	}
	query.Set("limit", strconv.Itoa(c.pageLimit))

	var all []json.RawMessage
	for {
		full := c.baseURL + path + "?" + query.Encode()
		body, err := c.doGet(ctx, full)
		if err != nil {
			return nil, err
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
	if c.userFields != "" {
		q.Set("opt_fields", c.userFields)
	}
	return c.fetchAll(ctx, "/users", q)
}

func (c *Client) Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error) {
	q := url.Values{}
	q.Set("workspace", workspaceGID)
	if c.projectFields != "" {
		q.Set("opt_fields", c.projectFields)
	}
	return c.fetchAll(ctx, "/projects", q)
}

type oneResponse struct {
	Data json.RawMessage `json:"data"`
}

func (c *Client) fetchOne(ctx context.Context, path string, query url.Values) (json.RawMessage, error) {
	full := c.baseURL + path
	if len(query) > 0 {
		full += "?" + query.Encode()
	}
	body, err := c.doGet(ctx, full)
	if err != nil {
		return nil, err
	}

	var one oneResponse
	if err := json.Unmarshal(body, &one); err != nil {
		return nil, fmt.Errorf("decode %s response: %w", path, err)
	}
	return one.Data, nil
}

func (c *Client) GetUser(ctx context.Context, gid string) (json.RawMessage, error) {
	q := url.Values{}
	if c.userFields != "" {
		q.Set("opt_fields", c.userFields)
	}
	return c.fetchOne(ctx, "/users/"+gid, q)
}

func (c *Client) GetProject(ctx context.Context, gid string) (json.RawMessage, error) {
	q := url.Values{}
	if c.projectFields != "" {
		q.Set("opt_fields", c.projectFields)
	}
	return c.fetchOne(ctx, "/projects/"+gid, q)
}
