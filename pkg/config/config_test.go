package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadEnvAndDefaults(t *testing.T) {
	yamlPath := filepath.Join(t.TempDir(), "config.yaml")
	content := `
node_id: yaml-node
data_dir: /tmp/quorum-yaml
raft_addr: 127.0.0.1:7101
http_addr: :8101
bootstrap: true
barrier_timeout: 4s
`
	if err := os.WriteFile(yamlPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(yamlPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.NodeID != "yaml-node" || !cfg.Bootstrap || cfg.BarrierTimeout != 4*time.Second {
		t.Fatalf("unexpected YAML config: %+v", cfg)
	}

	t.Setenv("QUORUMDB_NODE_ID", "env-node")
	t.Setenv("QUORUMDB_SEEDS", "http://seed1:8081, http://seed2:8081")
	if err := ApplyEnv(&cfg); err != nil {
		t.Fatalf("ApplyEnv: %v", err)
	}
	ApplyDefaults(&cfg)

	if cfg.NodeID != "env-node" {
		t.Fatalf("expected env override node_id=env-node, got %q", cfg.NodeID)
	}
	if len(cfg.Seeds) != 2 || cfg.Seeds[1] != "http://seed2:8081" {
		t.Fatalf("unexpected seeds: %+v", cfg.Seeds)
	}
	if cfg.HTTPAdvertise != "127.0.0.1:8101" {
		t.Fatalf("expected default HTTPAdvertise 127.0.0.1:8101, got %q", cfg.HTTPAdvertise)
	}
	if cfg.ApplyTimeout != 5*time.Second {
		t.Fatalf("expected default ApplyTimeout 5s, got %v", cfg.ApplyTimeout)
	}
}
