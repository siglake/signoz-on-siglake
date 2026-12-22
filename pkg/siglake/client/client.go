// Package client asks Siglake's reader over HTTP and gives its answers, sent as Arrow, as rows.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
)

var (
	CodeQuestion    = errors.MustNewCode("siglake_question")
	CodeUnavailable = errors.MustNewCode("siglake_unavailable")
	CodeMemory      = errors.MustNewCode("siglake_memory")
	CodeToken       = errors.MustNewCode("siglake_token")
	CodeFailed      = errors.MustNewCode("siglake_failed")
	CodeTimeout     = errors.MustNewCode("siglake_timeout")
	CodeCanceled    = errors.MustNewCode("siglake_canceled")
)

const (
	arrowStream = "application/vnd.apache.arrow.stream"
	// tries is how often a question is asked when the reader says to come back.
	tries = 4
)

type Config struct {
	// Endpoint is the reader's address, e.g. http://siglake-query:7280.
	Endpoint string
	// Token is what the reader's tokens file names, empty where it has none.
	Token        string
	MaxIdleConns int
	DialTimeout  time.Duration
}

type Client struct {
	http     *http.Client
	endpoint string
	token    string
}

func New(config Config) (*Client, error) {
	if !strings.HasPrefix(config.Endpoint, "http://") && !strings.HasPrefix(config.Endpoint, "https://") {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "telemetrystore::siglake::endpoint is not an http address: %q", config.Endpoint)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = config.MaxIdleConns
	transport.MaxIdleConnsPerHost = config.MaxIdleConns
	transport.TLSHandshakeTimeout = config.DialTimeout
	return &Client{http: &http.Client{Transport: transport}, endpoint: strings.TrimRight(config.Endpoint, "/"), token: config.Token}, nil
}

func (c *Client) Close() { c.http.CloseIdleConnections() }

type question struct {
	Query     string `json:"query"`
	TimeoutMS int64  `json:"timeout_ms,omitempty"`
}

// Ask sends one question and gives its rows as they come. The rows must be closed.
func (c *Client) Ask(ctx context.Context, sql string) (*Rows, error) {
	reply, err := c.send(ctx, "/api/v1/sql", sql, arrowStream)
	if err != nil {
		return nil, err
	}
	return newRows(ctx, reply)
}

// Explain gives the plan of a question as text. It reads no row.
func (c *Client) Explain(ctx context.Context, sql string) (string, error) {
	reply, err := c.send(ctx, "/api/v1/explain", sql, "text/plain")
	if err != nil {
		return "", err
	}
	defer reply.Body.Close()
	said, err := io.ReadAll(reply.Body)
	if err != nil {
		return "", failure(ctx, err)
	}
	return string(said), nil
}

// Ping asks whether the reader is there and answers.
func (c *Client) Ping(ctx context.Context) error {
	rows, err := c.Ask(ctx, "select 1 as one")
	if err != nil {
		return err
	}
	return rows.Close()
}

func (c *Client) send(ctx context.Context, path, sql, accept string) (*http.Response, error) {
	asked := question{Query: sql}
	if at, ok := ctx.Deadline(); ok {
		asked.TimeoutMS = max(time.Until(at).Milliseconds(), 1)
	}
	body, err := json.Marshal(asked)
	if err != nil {
		return nil, errors.WrapInternalf(err, CodeFailed, "the question could not be written")
	}
	for try := 1; ; try++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
		if err != nil {
			return nil, errors.WrapInternalf(err, CodeFailed, "the question could not be sent")
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", accept)
		request.Header.Set("TE", "trailers")
		if c.token != "" {
			request.Header.Set("Authorization", "Bearer "+c.token)
		}
		reply, err := c.http.Do(request)
		if err != nil {
			return nil, failure(ctx, err)
		}
		if reply.StatusCode == http.StatusOK {
			return reply, nil
		}
		again := reply.StatusCode == http.StatusServiceUnavailable && try < tries
		said := refusal(reply, sql)
		if !again {
			return nil, said
		}
		select {
		case <-ctx.Done():
			return nil, failure(ctx, ctx.Err())
		case <-time.After(time.Duration(try) * 250 * time.Millisecond):
		}
	}
}

// refusal is the reader's reply to a question it did not answer, as SigNoz's kind of error.
func refusal(reply *http.Response, sql string) error {
	defer reply.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(reply.Body, 64<<10))
	var said struct {
		Error string `json:"error"`
		Kind  string `json:"kind"`
	}
	if json.Unmarshal(raw, &said) != nil || said.Error == "" {
		said.Error = strings.TrimSpace(string(raw))
	}
	switch said.Kind {
	case "question":
		return errors.NewInvalidInputf(CodeQuestion, "Siglake did not take the question: %s", said.Error)
	case "time":
		return errors.NewTimeoutf(CodeTimeout, "query timed out: %s", said.Error)
	case "memory":
		return errors.Newf(errors.TypeTooManyRequests, CodeMemory, "the question needs more memory than Siglake's reader gives: %s", said.Error)
	case "token":
		return errors.NewForbiddenf(CodeToken, "Siglake refused the token: %s", said.Error)
	case "busy", "catalog", "store":
		return errors.Newf(errors.TypeTooManyRequests, CodeUnavailable, "Siglake cannot answer at the moment: %s", said.Error)
	}
	return errors.NewInternalf(CodeFailed, "Siglake answered %d: %s", reply.StatusCode, said.Error)
}

func failure(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return errors.WrapTimeoutf(err, CodeTimeout, "query timed out")
	case errors.Is(err, context.Canceled):
		return errors.WrapCanceledf(err, CodeCanceled, "query canceled")
	}
	return errors.WrapInternalf(err, CodeUnavailable, "Siglake's reader could not be reached or ended its answer short")
}
