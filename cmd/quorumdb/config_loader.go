package main

import (
	"flag"
	"strings"
	"time"

	"github.com/quorumdb/quorumdb/pkg/config"
)

type optBool struct {
	set bool
	val bool
}

func (b *optBool) Set(s string) error {
	b.set = true
	if s == "" || strings.EqualFold(s, "true") || s == "1" {
		b.val = true
		return nil
	}
	if strings.EqualFold(s, "false") || s == "0" {
		b.val = false
		return nil
	}
	return flag.ErrHelp
}

func (b *optBool) String() string {
	if b != nil && b.set && b.val {
		return "true"
	}
	return "false"
}

func (b *optBool) IsBoolFlag() bool { return true }

type optDuration struct {
	set bool
	val time.Duration
}

func (d *optDuration) Set(s string) error {
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.set = true
	d.val = v
	return nil
}

func (d *optDuration) String() string {
	if d != nil && d.set {
		return d.val.String()
	}
	return "0s"
}

// loadEffectiveConfig loads YAML config, overlays QUORUMDB_* environment variables,
// applies CLI flags, and fills defaults.
func loadEffectiveConfig() (config.Config, error) {
	var (
		configPath    string
		nodeID        string
		dataDir       string
		raftAddr      string
		raftAdvertise string
		httpAddr      string
		httpAdvertise string
		seedsCSV      string
		bootstrap     optBool
		barrier       optDuration
		applyTimeout  optDuration
	)

	flag.StringVar(&configPath, "config", "", "path to YAML configuration file")
	flag.StringVar(&nodeID, "node-id", "", "unique node identifier")
	flag.StringVar(&dataDir, "data-dir", "", "directory for B+Tree and Raft state")
	flag.StringVar(&raftAddr, "raft-addr", "", "Raft TCP bind address (host:port)")
	flag.StringVar(&raftAdvertise, "raft-advertise", "", "Raft TCP advertise address (host:port)")
	flag.StringVar(&httpAddr, "http-addr", "", "HTTP API bind address")
	flag.StringVar(&httpAdvertise, "http-advertise", "", "HTTP API advertise address for leader redirects")
	flag.StringVar(&seedsCSV, "seeds", "", "comma-separated HTTP seed URLs for auto-join")
	flag.Var(&bootstrap, "bootstrap", "bootstrap a single-node cluster if no existing state")
	flag.Var(&barrier, "barrier-timeout", "leader linearizable read barrier timeout")
	flag.Var(&applyTimeout, "apply-timeout", "Raft log apply timeout")
	flag.Parse()

	cfg, err := config.Load(configPath)
	if err != nil {
		return config.Config{}, err
	}
	if err := config.ApplyEnv(&cfg); err != nil {
		return config.Config{}, err
	}

	if nodeID != "" {
		cfg.NodeID = nodeID
	}
	if dataDir != "" {
		cfg.DataDir = dataDir
	}
	if raftAddr != "" {
		cfg.RaftAddr = raftAddr
	}
	if raftAdvertise != "" {
		cfg.RaftAdvertise = raftAdvertise
	}
	if httpAddr != "" {
		cfg.HTTPAddr = httpAddr
	}
	if httpAdvertise != "" {
		cfg.HTTPAdvertise = httpAdvertise
	}
	if bootstrap.set {
		cfg.Bootstrap = bootstrap.val
	}
	if barrier.set {
		cfg.BarrierTimeout = barrier.val
	}
	if applyTimeout.set {
		cfg.ApplyTimeout = applyTimeout.val
	}
	if seedsCSV != "" {
		parts := strings.Split(seedsCSV, ",")
		seeds := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				seeds = append(seeds, p)
			}
		}
		cfg.Seeds = seeds
	}

	config.ApplyDefaults(&cfg)
	return cfg, nil
}
