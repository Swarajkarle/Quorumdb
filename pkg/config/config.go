package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config defines runtime configuration for a QuorumDB node.
type Config struct {
	NodeID            string        `yaml:"node_id"`
	DataDir           string        `yaml:"data_dir"`
	RaftAddr          string        `yaml:"raft_addr"`
	RaftAdvertise     string        `yaml:"raft_advertise"`
	HTTPAddr          string        `yaml:"http_addr"`
	HTTPAdvertise     string        `yaml:"http_advertise"`
	Bootstrap         bool          `yaml:"bootstrap"`
	Seeds             []string      `yaml:"seeds"`
	BarrierTimeout    time.Duration `yaml:"barrier_timeout"`
	ApplyTimeout      time.Duration `yaml:"apply_timeout"`
	SnapshotInterval  time.Duration `yaml:"snapshot_interval"`
	SnapshotThreshold uint64        `yaml:"snapshot_threshold"`
}

// Load reads YAML configuration from path. If path is empty or does not exist,
// an empty Config and nil error are returned.
func Load(path string) (Config, error) {
	var cfg Config
	if path == "" {
		return cfg, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return cfg, fmt.Errorf("read config %q: %w", path, err)
	}

	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

// ApplyEnv overlays QUORUMDB_* environment variables onto cfg when set.
func ApplyEnv(cfg *Config) error {
	if v := os.Getenv("QUORUMDB_NODE_ID"); v != "" {
		cfg.NodeID = v
	}
	if v := os.Getenv("QUORUMDB_DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	if v := os.Getenv("QUORUMDB_RAFT_ADDR"); v != "" {
		cfg.RaftAddr = v
	}
	if v := os.Getenv("QUORUMDB_RAFT_ADVERTISE"); v != "" {
		cfg.RaftAdvertise = v
	}
	if v := os.Getenv("QUORUMDB_HTTP_ADDR"); v != "" {
		cfg.HTTPAddr = v
	}
	if v := os.Getenv("QUORUMDB_HTTP_ADVERTISE"); v != "" {
		cfg.HTTPAdvertise = v
	}
	if v := os.Getenv("QUORUMDB_BOOTSTRAP"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid QUORUMDB_BOOTSTRAP %q: %w", v, err)
		}
		cfg.Bootstrap = b
	}
	if v := os.Getenv("QUORUMDB_SEEDS"); v != "" {
		parts := strings.Split(v, ",")
		seeds := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				seeds = append(seeds, p)
			}
		}
		cfg.Seeds = seeds
	}
	if v := os.Getenv("QUORUMDB_BARRIER_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid QUORUMDB_BARRIER_TIMEOUT %q: %w", v, err)
		}
		cfg.BarrierTimeout = d
	}
	if v := os.Getenv("QUORUMDB_APPLY_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid QUORUMDB_APPLY_TIMEOUT %q: %w", v, err)
		}
		cfg.ApplyTimeout = d
	}
	if v := os.Getenv("QUORUMDB_SNAPSHOT_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid QUORUMDB_SNAPSHOT_INTERVAL %q: %w", v, err)
		}
		cfg.SnapshotInterval = d
	}
	if v := os.Getenv("QUORUMDB_SNAPSHOT_THRESHOLD"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid QUORUMDB_SNAPSHOT_THRESHOLD %q: %w", v, err)
		}
		cfg.SnapshotThreshold = n
	}
	return nil
}

// ApplyDefaults fills any unset fields with sensible defaults.
func ApplyDefaults(cfg *Config) {
	if cfg.NodeID == "" {
		cfg.NodeID = "node1"
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "./data"
	}
	if cfg.RaftAddr == "" {
		cfg.RaftAddr = "127.0.0.1:7001"
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8081"
	}
	if cfg.HTTPAdvertise == "" {
		if strings.HasPrefix(cfg.HTTPAddr, ":") {
			cfg.HTTPAdvertise = "127.0.0.1" + cfg.HTTPAddr
		} else {
			cfg.HTTPAdvertise = cfg.HTTPAddr
		}
	}
	if cfg.BarrierTimeout <= 0 {
		cfg.BarrierTimeout = 3 * time.Second
	}
	if cfg.ApplyTimeout <= 0 {
		cfg.ApplyTimeout = 5 * time.Second
	}
	if cfg.SnapshotInterval <= 0 {
		cfg.SnapshotInterval = 30 * time.Second
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 8192
	}
}
