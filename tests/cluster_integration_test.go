package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quorumdb/quorumdb/pkg/api"
	"github.com/quorumdb/quorumdb/pkg/client"
	"github.com/quorumdb/quorumdb/pkg/cluster"
	"github.com/quorumdb/quorumdb/pkg/db"
)

type testNode struct {
	id     string
	store  *db.DB
	fsm    *cluster.FSM
	node   *cluster.Node
	http   *httptest.Server
	closed bool
}

func startTestNode(t *testing.T, id string, bootstrap bool) *testNode {
	t.Helper()
	dir := filepath.Join(t.TempDir(), id)
	store, err := db.Open(filepath.Join(dir, "quorum.db"))
	if err != nil {
		t.Fatalf("db.Open(%s): %v", id, err)
	}

	fsm := cluster.NewFSM(store)
	srvHolder := &api.Server{}
	_ = srvHolder

	// Start HTTP server after Raft node is created; pass dynamic httptest URL via a wrapper or set after.
	// Since httptest.NewUnstartedServer gives us the Listener address before Serve(), we can pass HTTPAdvertise immediately!
	mux := http.NewServeMux()
	ts := httptest.NewUnstartedServer(mux)
	httpAddr := "http://" + ts.Listener.Addr().String()

	node, err := cluster.StartNode(cluster.Config{
		NodeID:           id,
		RaftAddr:         "127.0.0.1:0",
		HTTPAdvertise:    httpAddr,
		DataDir:          dir,
		Bootstrap:        bootstrap,
		HeartbeatTimeout: 80 * time.Millisecond,
		ElectionTimeout:  150 * time.Millisecond,
		CommitTimeout:    20 * time.Millisecond,
		LogOutput:        io.Discard,
	}, fsm)
	if err != nil {
		ts.Close()
		_ = store.Close()
		t.Fatalf("StartNode(%s): %v", id, err)
	}

	apiSrv := api.New(node, store).WithTimeouts(3*time.Second, 5*time.Second)
	ts.Config.Handler = apiSrv.Handler()
	ts.Start()

	tn := &testNode{
		id:    id,
		store: store,
		fsm:   fsm,
		node:  node,
		http:  ts,
	}
	t.Cleanup(func() {
		tn.close()
	})
	return tn
}

func (tn *testNode) close() {
	if tn.closed {
		return
	}
	tn.closed = true
	tn.http.Close()
	_ = tn.node.Shutdown()
	_ = tn.store.Close()
}

func TestSingleNodeAPIAndObservability(t *testing.T) {
	n1 := startTestNode(t, "node1", true)
	if _, _, err := n1.node.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("WaitForLeader: %v", err)
	}
	if err := n1.node.RegisterSelfHTTPAddr(3 * time.Second); err != nil {
		t.Fatalf("RegisterSelfHTTPAddr: %v", err)
	}

	// Health & readiness probes
	for _, ep := range []string{"/healthz", "/readyz", "/status", "/metrics"} {
		resp, err := http.Get(n1.http.URL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d body=%s", ep, resp.StatusCode, body)
		}
		if ep == "/metrics" && !strings.Contains(string(body), "quorumdb_is_leader 1") {
			t.Fatalf("expected quorumdb_is_leader 1 in metrics, got:\n%s", body)
		}
	}

	// Batch write
	batchBody := `{"ops":[{"key":"b:1","value":"one"},{"key":"b:2","value":"two"},{"key":"b:3","value":"three"}]}`
	resp, err := http.Post(n1.http.URL+"/kv/batch", "application/json", strings.NewReader(batchBody))
	if err != nil {
		t.Fatalf("POST /kv/batch: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("batch status=%d", resp.StatusCode)
	}

	c, err := client.New(n1.http.URL)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	items, err := c.Scan("b:", "", "", 10, false)
	if err != nil || len(items) != 3 {
		t.Fatalf("Scan: items=%+v err=%v", items, err)
	}

	if err := c.CompareAndSet("b:1", "one", "uno", false); err != nil {
		t.Fatalf("CAS: %v", err)
	}
	if err := c.CompareAndSet("b:1", "one", "dos", false); err == nil {
		t.Fatalf("expected CAS mismatch error")
	}

	if err := c.Delete("b:2"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Get("b:2", false); err == nil {
		t.Fatalf("expected error getting deleted key")
	}
}

func TestThreeNodeRaftClusterFailoverAndMembership(t *testing.T) {
	n1 := startTestNode(t, "node1", true)
	if _, _, err := n1.node.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("node1 WaitForLeader: %v", err)
	}
	if err := n1.node.RegisterSelfHTTPAddr(3 * time.Second); err != nil {
		t.Fatalf("RegisterSelfHTTPAddr: %v", err)
	}

	n2 := startTestNode(t, "node2", false)
	n3 := startTestNode(t, "node3", false)

	c1, err := client.New(n1.http.URL)
	if err != nil {
		t.Fatalf("client.New(n1): %v", err)
	}
	if err := c1.Join("node2", n2.node.LocalRaftAddr(), n2.http.URL); err != nil {
		t.Fatalf("Join node2: %v", err)
	}
	if err := c1.Join("node3", n3.node.LocalRaftAddr(), n3.http.URL); err != nil {
		t.Fatalf("Join node3: %v", err)
	}

	// Confirm 3 servers in cluster config.
	cfg, err := c1.ClusterConfig()
	if err != nil {
		t.Fatalf("ClusterConfig: %v", err)
	}
	servers, _ := cfg["servers"].([]any)
	if len(servers) != 3 {
		t.Fatalf("expected 3 servers in Raft config, got %d (%+v)", len(servers), cfg)
	}

	// Connect client to follower n2 and verify transparent leader redirect on Put & Get.
	c2, err := client.New(n2.http.URL)
	if err != nil {
		t.Fatalf("client.New(n2): %v", err)
	}
	for i := 0; i < 30; i++ {
		if err := c2.Put(fmt.Sprintf("rk:%02d", i), fmt.Sprintf("rv:%02d", i)); err != nil {
			t.Fatalf("Put via follower redirect %d: %v", i, err)
		}
	}

	// Verify linearizable read via c2 (which redirected to leader).
	got, err := c2.Get("rk:15", false)
	if err != nil || got != "rv:15" {
		t.Fatalf("Get rk:15 = %q, err=%v", got, err)
	}

	// Verify direct non-stale read on follower n3 returns 409 Conflict with leader_http.
	resp, err := http.Get(n3.http.URL + "/kv?key=rk:15")
	if err != nil {
		t.Fatalf("GET follower: %v", err)
	}
	var redir map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&redir)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || redir["leader_http"] != n1.http.URL {
		t.Fatalf("expected 409 with leader_http=%s, got status=%d body=%+v", n1.http.URL, resp.StatusCode, redir)
	}

	// Verify stale read succeeds on follower n3 once replicated.
	deadline := time.Now().Add(3 * time.Second)
	var staleVal string
	for time.Now().Before(deadline) {
		r, err := http.Get(n3.http.URL + "/kv?key=rk:15&stale=true")
		if err == nil && r.StatusCode == http.StatusOK {
			b, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			staleVal = string(b)
			break
		}
		if r != nil {
			_ = r.Body.Close()
		}
		time.Sleep(25 * time.Millisecond)
	}
	if staleVal != "rv:15" {
		t.Fatalf("expected stale follower read rv:15, got %q", staleVal)
	}

	// Trigger snapshot on leader.
	if err := c1.Snapshot(); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	// Simulate leader failure: shut down node1 and verify node2/node3 elect a new leader.
	n1.close()

	var newLeader *testNode
	failoverDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(failoverDeadline) {
		if n2.node.IsLeader() {
			newLeader = n2
			break
		}
		if n3.node.IsLeader() {
			newLeader = n3
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if newLeader == nil {
		t.Fatalf("no new leader elected after node1 shutdown")
	}

	cNew, err := client.New(newLeader.http.URL)
	if err != nil {
		t.Fatalf("client.New(newLeader): %v", err)
	}
	if err := cNew.Put("after-failover", "survived"); err != nil {
		t.Fatalf("Put after failover: %v", err)
	}
	val, err := cNew.Get("rk:29", false)
	if err != nil || val != "rv:29" {
		t.Fatalf("Get rk:29 after failover = %q, err=%v", val, err)
	}

	// Remove dead node1 from Raft membership.
	if err := cNew.Remove("node1"); err != nil {
		t.Fatalf("Remove node1: %v", err)
	}
	cfgAfter, err := cNew.ClusterConfig()
	if err != nil {
		t.Fatalf("ClusterConfig after remove: %v", err)
	}
	serversAfter, _ := cfgAfter["servers"].([]any)
	if len(serversAfter) != 2 {
		t.Fatalf("expected 2 servers after removing node1, got %d", len(serversAfter))
	}

	// Verify raw HTTP PUT body works as well.
	req, _ := http.NewRequest(http.MethodPut, newLeader.http.URL+"/kv?key=raw-key", bytes.NewReader([]byte("raw-val")))
	putResp, err := http.DefaultClient.Do(req)
	if err != nil || putResp.StatusCode != http.StatusOK {
		t.Fatalf("raw PUT failed: err=%v resp=%v", err, putResp)
	}
	_ = putResp.Body.Close()
}
