package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// KVItem represents a key-value pair returned from a scan operation.
type KVItem struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type leaderRedirect struct {
	Error      string `json:"error"`
	Leader     string `json:"leader"`
	LeaderHTTP string `json:"leader_http"`
}

// Client is an HTTP client for QuorumDB that automatically follows leader redirects.
type Client struct {
	httpClient *http.Client
	baseURL    *url.URL
	maxHops    int
}

// New creates a QuorumDB Client targeting baseURL (e.g., "http://127.0.0.1:8081").
func New(baseURL string) (*Client, error) {
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, err
	}
	return &Client{
		httpClient: &http.Client{Timeout: 10 * time.Second},
		baseURL:    u,
		maxHops:    5,
	}, nil
}

// BaseURL returns the client's current target URL.
func (c *Client) BaseURL() string {
	return c.baseURL.String()
}

func (c *Client) followRedirect(body []byte) bool {
	var redir leaderRedirect
	if err := json.Unmarshal(body, &redir); err != nil {
		return false
	}

	if redir.LeaderHTTP != "" {
		target := redir.LeaderHTTP
		if !strings.HasPrefix(target, "http://") && !strings.HasPrefix(target, "https://") {
			target = "http://" + target
		}
		if u, err := url.Parse(target); err == nil {
			c.baseURL = u
			return true
		}
	}

	if redir.Leader != "" {
		host := redir.Leader
		if h, _, ok := strings.Cut(host, ":"); ok {
			host = h
		}
		port := c.baseURL.Port()
		if port == "" {
			port = "8081"
		}
		b := *c.baseURL
		b.Host = host + ":" + port
		c.baseURL = &b
		return true
	}

	return false
}

func (c *Client) doWithRedirect(method, path string, query url.Values, bodyBytes []byte) (int, []byte, error) {
	for hop := 0; hop < c.maxHops; hop++ {
		u := *c.baseURL
		u.Path = path
		if query != nil {
			u.RawQuery = query.Encode()
		} else {
			u.RawQuery = ""
		}

		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequest(method, u.String(), bodyReader)
		if err != nil {
			return 0, nil, err
		}
		if bodyBytes != nil && (method == http.MethodPost) {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return 0, nil, err
		}
		respBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return resp.StatusCode, nil, readErr
		}

		if resp.StatusCode == http.StatusConflict && c.followRedirect(respBytes) {
			continue
		}
		return resp.StatusCode, respBytes, nil
	}
	return 0, nil, errors.New("exceeded maximum leader redirects")
}

func extractAPIError(status int, body []byte) error {
	var errObj struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &errObj); err == nil && errObj.Error != "" {
		return fmt.Errorf("HTTP %d: %s", status, errObj.Error)
	}
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = http.StatusText(status)
	}
	return fmt.Errorf("HTTP %d: %s", status, msg)
}

// Get retrieves the value for key. When stale is true, follower reads are permitted.
func (c *Client) Get(key string, stale bool) (string, error) {
	q := url.Values{"key": {key}}
	if stale {
		q.Set("stale", "true")
	}
	status, body, err := c.doWithRedirect(http.MethodGet, "/kv", q, nil)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", extractAPIError(status, body)
	}
	return string(body), nil
}

// Put writes key and value via Raft consensus.
func (c *Client) Put(key, value string) error {
	q := url.Values{"key": {key}}
	status, body, err := c.doWithRedirect(http.MethodPut, "/kv", q, []byte(value))
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}

// Delete removes key via Raft consensus.
func (c *Client) Delete(key string) error {
	q := url.Values{"key": {key}}
	status, body, err := c.doWithRedirect(http.MethodDelete, "/kv", q, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}

// Scan queries sorted keys by prefix or [start, end) range.
func (c *Client) Scan(prefix, start, end string, limit int, stale bool) ([]KVItem, error) {
	q := url.Values{}
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if start != "" {
		q.Set("start", start)
	}
	if end != "" {
		q.Set("end", end)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if stale {
		q.Set("stale", "true")
	}
	status, body, err := c.doWithRedirect(http.MethodGet, "/kv/scan", q, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, extractAPIError(status, body)
	}
	var res struct {
		Items []KVItem `json:"items"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, err
	}
	return res.Items, nil
}

// CompareAndSet performs an atomic conditional write.
func (c *Client) CompareAndSet(key, expected, value string, expectAbsent bool) error {
	payload, err := json.Marshal(map[string]any{
		"key":           key,
		"expected":      expected,
		"value":         value,
		"expect_absent": expectAbsent,
	})
	if err != nil {
		return err
	}
	status, body, err := c.doWithRedirect(http.MethodPost, "/kv/cas", nil, payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}

// Status returns node status JSON.
func (c *Client) Status() (map[string]any, error) {
	status, body, err := c.doWithRedirect(http.MethodGet, "/status", nil, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, extractAPIError(status, body)
	}
	var res map[string]any
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// ClusterConfig returns current Raft cluster membership.
func (c *Client) ClusterConfig() (map[string]any, error) {
	status, body, err := c.doWithRedirect(http.MethodGet, "/raft/config", nil, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, extractAPIError(status, body)
	}
	var res map[string]any
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// Join adds a voting node to the cluster.
func (c *Client) Join(id, raftAddr, httpAddr string) error {
	payload, err := json.Marshal(map[string]string{
		"id":        id,
		"raft_addr": raftAddr,
		"http_addr": httpAddr,
	})
	if err != nil {
		return err
	}
	status, body, err := c.doWithRedirect(http.MethodPost, "/join", nil, payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}

// Remove removes a node from the cluster.
func (c *Client) Remove(id string) error {
	payload, err := json.Marshal(map[string]string{"id": id})
	if err != nil {
		return err
	}
	status, body, err := c.doWithRedirect(http.MethodPost, "/remove", nil, payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}

// Snapshot triggers an immediate Raft snapshot on the connected node.
func (c *Client) Snapshot() error {
	status, body, err := c.doWithRedirect(http.MethodPost, "/raft/snapshot", nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractAPIError(status, body)
	}
	return nil
}
