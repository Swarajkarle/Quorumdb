package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/quorumdb/quorumdb/pkg/btree"
	"github.com/quorumdb/quorumdb/pkg/cluster"
	"github.com/quorumdb/quorumdb/pkg/db"
)

// Server exposes the QuorumDB HTTP API for key-value operations, cluster management,
// health checks, and Prometheus metrics.
type Server struct {
	node           *cluster.Node
	db             *db.DB
	barrierTimeout time.Duration
	applyTimeout   time.Duration
	startedAt      time.Time

	reqTotal  atomic.Uint64
	getOps    atomic.Uint64
	putOps    atomic.Uint64
	deleteOps atomic.Uint64
	scanOps   atomic.Uint64
	casOps    atomic.Uint64
	batchOps  atomic.Uint64
}

// New creates an HTTP Server backed by node and database.
func New(node *cluster.Node, database *db.DB) *Server {
	return &Server{
		node:           node,
		db:             database,
		barrierTimeout: 3 * time.Second,
		applyTimeout:   5 * time.Second,
		startedAt:      time.Now(),
	}
}

// WithTimeouts configures linearizable read barrier and Raft write timeouts.
func (s *Server) WithTimeouts(barrierTimeout, applyTimeout time.Duration) *Server {
	if barrierTimeout > 0 {
		s.barrierTimeout = barrierTimeout
	}
	if applyTimeout > 0 {
		s.applyTimeout = applyTimeout
	}
	return s
}

// Handler returns an http.Handler with all QuorumDB routes registered.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.Register(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.reqTotal.Add(1)
		mux.ServeHTTP(w, r)
	})
}

// Register attaches all QuorumDB API routes onto mux.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/kv", s.handleKV)
	mux.HandleFunc("/kv/scan", s.handleScan)
	mux.HandleFunc("/kv/cas", s.handleCAS)
	mux.HandleFunc("/kv/batch", s.handleBatch)
	mux.HandleFunc("/join", s.handleJoin)
	mux.HandleFunc("/remove", s.handleRemove)
	mux.HandleFunc("/raft/config", s.handleRaftConfig)
	mux.HandleFunc("/raft/stats", s.handleRaftStats)
	mux.HandleFunc("/raft/snapshot", s.handleRaftSnapshot)
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) writeError(w http.ResponseWriter, status int, msg string) {
	s.writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) writeNotLeader(w http.ResponseWriter) {
	leaderRaft, leaderID := s.node.Leader()
	leaderHTTP := s.node.LeaderHTTPAddr()
	if leaderHTTP != "" {
		w.Header().Set("X-QuorumDB-Leader-HTTP", leaderHTTP)
	}
	s.writeJSON(w, http.StatusConflict, map[string]string{
		"error":       "node is not cluster leader",
		"leader_id":   string(leaderID),
		"leader":      string(leaderRaft),
		"leader_http": leaderHTTP,
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"node_id": s.node.NodeID(),
	})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	leaderAddr, leaderID := s.node.Leader()
	if leaderAddr == "" || leaderID == "" {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":  "not_ready",
			"reason":  "no elected leader",
			"node_id": s.node.NodeID(),
		})
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ready",
		"node_id":   s.node.NodeID(),
		"leader_id": string(leaderID),
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	leaderRaft, leaderID := s.node.Leader()
	stats := s.node.Raft().Stats()
	dbStats, _ := s.db.Stats()

	term, _ := strconv.ParseUint(stats["term"], 10, 64)
	commitIdx := s.node.Raft().CommitIndex()
	appliedIdx := s.node.Raft().AppliedIndex()

	s.writeJSON(w, http.StatusOK, map[string]any{
		"node_id":        s.node.NodeID(),
		"state":          s.node.State(),
		"is_leader":      s.node.IsLeader(),
		"leader_id":      string(leaderID),
		"leader":         string(leaderRaft),
		"leader_http":    s.node.LeaderHTTPAddr(),
		"raft_addr":      s.node.LocalRaftAddr(),
		"http_addr":      s.node.HTTPAdvertise(),
		"term":           term,
		"commit_index":   commitIdx,
		"applied_index":  appliedIdx,
		"uptime_seconds": time.Since(s.startedAt).Seconds(),
		"db":             dbStats,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	stats := s.node.Raft().Stats()
	term, _ := strconv.ParseUint(stats["term"], 10, 64)
	dbStats, _ := s.db.Stats()
	isLeader := 0
	if s.node.IsLeader() {
		isLeader = 1
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_up Node health status (1 = up).\n# TYPE quorumdb_up gauge\nquorumdb_up 1\n")
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_is_leader Whether this node is the current Raft leader.\n# TYPE quorumdb_is_leader gauge\nquorumdb_is_leader %d\n", isLeader)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_raft_term Current Raft term.\n# TYPE quorumdb_raft_term gauge\nquorumdb_raft_term %d\n", term)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_raft_commit_index Highest Raft log index committed.\n# TYPE quorumdb_raft_commit_index gauge\nquorumdb_raft_commit_index %d\n", s.node.Raft().CommitIndex())
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_raft_applied_index Highest Raft log index applied to FSM.\n# TYPE quorumdb_raft_applied_index gauge\nquorumdb_raft_applied_index %d\n", s.node.Raft().AppliedIndex())
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_keys_total Current number of keys in the B+Tree.\n# TYPE quorumdb_keys_total gauge\nquorumdb_keys_total %d\n", dbStats.ItemCount)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_btree_generation Current CoW superblock generation.\n# TYPE quorumdb_btree_generation counter\nquorumdb_btree_generation %d\n", dbStats.Generation)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_btree_pages_allocated Total pages allocated in storage.\n# TYPE quorumdb_btree_pages_allocated gauge\nquorumdb_btree_pages_allocated %d\n", dbStats.NextPageID)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_btree_free_pages Number of reusable free pages.\n# TYPE quorumdb_btree_free_pages gauge\nquorumdb_btree_free_pages %d\n", dbStats.FreePageCount)
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_http_requests_total Total HTTP requests handled.\n# TYPE quorumdb_http_requests_total counter\nquorumdb_http_requests_total %d\n", s.reqTotal.Load())
	_, _ = fmt.Fprintf(w, "# HELP quorumdb_kv_ops_total Total KV operations by type.\n# TYPE quorumdb_kv_ops_total counter\n")
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"get\"} %d\n", s.getOps.Load())
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"put\"} %d\n", s.putOps.Load())
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"delete\"} %d\n", s.deleteOps.Load())
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"scan\"} %d\n", s.scanOps.Load())
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"cas\"} %d\n", s.casOps.Load())
	_, _ = fmt.Fprintf(w, "quorumdb_kv_ops_total{op=\"batch\"} %d\n", s.batchOps.Load())
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	keyStr := r.URL.Query().Get("key")
	if keyStr == "" {
		s.writeError(w, http.StatusBadRequest, "missing key query parameter")
		return
	}
	key := []byte(keyStr)

	switch r.Method {
	case http.MethodGet:
		s.getOps.Add(1)
		stale := strings.EqualFold(r.URL.Query().Get("stale"), "true") || r.URL.Query().Get("stale") == "1"
		if s.node.IsLeader() {
			if err := s.node.Barrier(s.barrierTimeout); err != nil {
				s.writeError(w, http.StatusServiceUnavailable, err.Error())
				return
			}
		} else if !stale {
			s.writeNotLeader(w)
			return
		}

		val, err := s.db.Get(key)
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				s.writeError(w, http.StatusNotFound, err.Error())
				return
			}
			s.writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		if r.URL.Query().Get("format") == "json" {
			s.writeJSON(w, http.StatusOK, map[string]string{
				"key":   keyStr,
				"value": string(val),
			})
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(val)

	case http.MethodPut:
		s.putOps.Add(1)
		if !s.node.IsLeader() {
			s.writeNotLeader(w)
			return
		}

		var value []byte
		if r.URL.Query().Has("value") {
			value = []byte(r.URL.Query().Get("value"))
		} else {
			var err error
			value, err = io.ReadAll(io.LimitReader(r.Body, btree.MaxValueSize+1))
			if err != nil {
				s.writeError(w, http.StatusBadRequest, err.Error())
				return
			}
		}

		if len(key) > btree.MaxKeySize {
			s.writeError(w, http.StatusBadRequest, btree.ErrKeyTooLarge.Error())
			return
		}
		if len(value) > btree.MaxValueSize {
			s.writeError(w, http.StatusBadRequest, btree.ErrValueTooLarge.Error())
			return
		}

		cmd := cluster.Command{Type: cluster.CmdPut, Key: key, Value: value}
		if err := s.node.Apply(cmd, s.applyTimeout); err != nil {
			s.handleApplyError(w, err)
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": keyStr})

	case http.MethodDelete:
		s.deleteOps.Add(1)
		if !s.node.IsLeader() {
			s.writeNotLeader(w)
			return
		}

		cmd := cluster.Command{Type: cluster.CmdDelete, Key: key}
		if err := s.node.Apply(cmd, s.applyTimeout); err != nil {
			s.handleApplyError(w, err)
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": keyStr})

	default:
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.scanOps.Add(1)

	stale := strings.EqualFold(r.URL.Query().Get("stale"), "true") || r.URL.Query().Get("stale") == "1"
	if s.node.IsLeader() {
		if err := s.node.Barrier(s.barrierTimeout); err != nil {
			s.writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
	} else if !stale {
		s.writeNotLeader(w)
		return
	}

	limit := 100
	if lStr := r.URL.Query().Get("limit"); lStr != "" {
		parsed, err := strconv.Atoi(lStr)
		if err != nil || parsed < 0 {
			s.writeError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = parsed
	}

	var (
		items []btree.Item
		err   error
	)
	if prefix := r.URL.Query().Get("prefix"); prefix != "" {
		items, err = s.db.ScanPrefix([]byte(prefix), limit)
	} else {
		var start, end []byte
		if sVal := r.URL.Query().Get("start"); sVal != "" {
			start = []byte(sVal)
		}
		if eVal := r.URL.Query().Get("end"); eVal != "" {
			end = []byte(eVal)
		}
		items, err = s.db.Scan(start, end, limit)
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	type kvItem struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	respItems := make([]kvItem, len(items))
	for i, it := range items {
		respItems[i] = kvItem{Key: string(it.Key), Value: string(it.Value)}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"items": respItems,
		"count": len(respItems),
	})
}

func (s *Server) handleCAS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.casOps.Add(1)

	if !s.node.IsLeader() {
		s.writeNotLeader(w)
		return
	}

	var req struct {
		Key          string `json:"key"`
		Expected     string `json:"expected"`
		Value        string `json:"value"`
		ExpectAbsent bool   `json:"expect_absent"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Key == "" {
		s.writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	cmd := cluster.Command{
		Type:         cluster.CmdCompareAndSet,
		Key:          []byte(req.Key),
		Expected:     []byte(req.Expected),
		Value:        []byte(req.Value),
		ExpectAbsent: req.ExpectAbsent,
	}
	if err := s.node.Apply(cmd, s.applyTimeout); err != nil {
		s.handleApplyError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": req.Key})
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.batchOps.Add(1)

	if !s.node.IsLeader() {
		s.writeNotLeader(w)
		return
	}

	var req struct {
		Ops []struct {
			Delete bool   `json:"delete"`
			Key    string `json:"key"`
			Value  string `json:"value"`
		} `json:"ops"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(req.Ops) == 0 {
		s.writeError(w, http.StatusBadRequest, "ops cannot be empty")
		return
	}

	ops := make([]cluster.BatchOpCommand, len(req.Ops))
	for i, op := range req.Ops {
		if op.Key == "" {
			s.writeError(w, http.StatusBadRequest, "op key cannot be empty")
			return
		}
		ops[i] = cluster.BatchOpCommand{
			Delete: op.Delete,
			Key:    []byte(op.Key),
			Value:  []byte(op.Value),
		}
	}

	cmd := cluster.Command{Type: cluster.CmdBatch, Ops: ops}
	if err := s.node.Apply(cmd, s.applyTimeout); err != nil {
		s.handleApplyError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "applied": len(ops)})
}

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var raw struct {
		ID         string `json:"id"`
		LegacyID   string `json:"ID"`
		RaftAddr   string `json:"raft_addr"`
		LegacyRaft string `json:"RaftAddr"`
		HTTPAddr   string `json:"http_addr"`
	}
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id := raw.ID
	if id == "" {
		id = raw.LegacyID
	}
	raftAddr := raw.RaftAddr
	if raftAddr == "" {
		raftAddr = raw.LegacyRaft
	}
	if id == "" || raftAddr == "" {
		s.writeError(w, http.StatusBadRequest, "id and raft_addr are required")
		return
	}

	if !s.node.IsLeader() {
		s.writeNotLeader(w)
		return
	}

	if err := s.node.AddVoter(id, raftAddr, raw.HTTPAddr); err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id, "raft_addr": raftAddr})
}

func (s *Server) handleRemove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var raw struct {
		ID       string `json:"id"`
		LegacyID string `json:"ID"`
	}
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id := raw.ID
	if id == "" {
		id = raw.LegacyID
	}
	if id == "" {
		s.writeError(w, http.StatusBadRequest, "id is required")
		return
	}

	if !s.node.IsLeader() {
		s.writeNotLeader(w)
		return
	}

	if err := s.node.RemoveServer(id); err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": id})
}

func (s *Server) handleRaftConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	f := s.node.Raft().GetConfiguration()
	if err := f.Error(); err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	leaderRaft, leaderID := s.node.Leader()
	peerHTTP := s.node.FSM().AllPeerHTTPAddrs()

	type serverInfo struct {
		ID       string `json:"id"`
		Address  string `json:"address"`
		HTTPAddr string `json:"http_addr,omitempty"`
		Suffrage string `json:"suffrage"`
	}

	cfg := f.Configuration()
	servers := make([]serverInfo, 0, len(cfg.Servers))
	for _, sv := range cfg.Servers {
		httpAddr := peerHTTP[string(sv.ID)]
		if string(sv.ID) == s.node.NodeID() && httpAddr == "" {
			httpAddr = s.node.HTTPAdvertise()
		}
		servers = append(servers, serverInfo{
			ID:       string(sv.ID),
			Address:  string(sv.Address),
			HTTPAddr: httpAddr,
			Suffrage: suffrageToString(sv.Suffrage),
		})
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"leader_id":   string(leaderID),
		"leader":      string(leaderRaft),
		"leader_http": s.node.LeaderHTTPAddr(),
		"servers":     servers,
	})
}

func (s *Server) handleRaftStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.writeJSON(w, http.StatusOK, s.node.Raft().Stats())
}

func (s *Server) handleRaftSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if err := s.node.Snapshot(); err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleApplyError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, btree.ErrKeyNotFound):
		s.writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, db.ErrCASMismatch):
		s.writeError(w, http.StatusPreconditionFailed, err.Error())
	case errors.Is(err, btree.ErrKeyEmpty), errors.Is(err, btree.ErrKeyTooLarge), errors.Is(err, btree.ErrValueTooLarge):
		s.writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		s.writeNotLeader(w)
	default:
		s.writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func suffrageToString(s raft.ServerSuffrage) string {
	switch s {
	case raft.Voter:
		return "voter"
	case raft.Staging:
		return "staging"
	case raft.Nonvoter:
		return "nonvoter"
	default:
		return "unknown"
	}
}
