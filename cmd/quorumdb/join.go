package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type joinRequest struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr,omitempty"`
}

type leaderRedirectResp struct {
	Leader     string `json:"leader"`
	LeaderHTTP string `json:"leader_http"`
}

func joinCluster(ctx context.Context, logger *log.Logger, seeds []string, nodeID, raftAddr, httpAddr string) {
	if len(seeds) == 0 {
		return
	}

	client := &http.Client{Timeout: 5 * time.Second}
	backoff := 1 * time.Second
	const maxBackoff = 15 * time.Second

	if isAlreadyMember(ctx, client, seeds, nodeID) {
		logger.Printf("node %s already present in cluster membership; skipping auto-join", nodeID)
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}

		for _, seed := range seeds {
			if ctx.Err() != nil {
				return
			}
			ok, err := tryJoinSeed(ctx, client, seed, joinRequest{
				ID:       nodeID,
				RaftAddr: raftAddr,
				HTTPAddr: httpAddr,
			})
			if ok {
				logger.Printf("joined cluster via seed %s", seed)
				return
			}
			if err != nil {
				logger.Printf("join attempt to %s failed: %v", seed, err)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}

		backoff = time.Duration(float64(backoff) * 1.5)
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func tryJoinSeed(ctx context.Context, client *http.Client, seed string, jr joinRequest) (bool, error) {
	base, err := url.Parse(seed)
	if err != nil {
		return false, err
	}
	joinURL := *base
	joinURL.Path = "/join"

	body, err := json.Marshal(jr)
	if err != nil {
		return false, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, joinURL.String(), bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusOK {
		return true, nil
	}

	if resp.StatusCode == http.StatusConflict {
		var redir leaderRedirectResp
		if err := json.NewDecoder(resp.Body).Decode(&redir); err == nil && redir.LeaderHTTP != "" {
			leaderBase := redir.LeaderHTTP
			if !strings.HasPrefix(leaderBase, "http://") && !strings.HasPrefix(leaderBase, "https://") {
				leaderBase = "http://" + leaderBase
			}
			return tryJoinDirect(ctx, client, leaderBase, jr)
		}
	}

	return false, fmt.Errorf("unexpected status %d", resp.StatusCode)
}

func tryJoinDirect(ctx context.Context, client *http.Client, baseURL string, jr joinRequest) (bool, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return false, err
	}
	u.Path = "/join"

	body, err := json.Marshal(jr)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK, nil
}

func isAlreadyMember(ctx context.Context, client *http.Client, seeds []string, nodeID string) bool {
	for _, seed := range seeds {
		u, err := url.Parse(seed)
		if err != nil {
			continue
		}
		u.Path = "/raft/config"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var cfg struct {
			Servers []struct {
				ID string `json:"id"`
			} `json:"servers"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&cfg)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK && decErr == nil {
			for _, sv := range cfg.Servers {
				if sv.ID == nodeID {
					return true
				}
			}
		}
	}
	return false
}
