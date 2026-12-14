package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/quorumdb/quorumdb/pkg/api"
	"github.com/quorumdb/quorumdb/pkg/cluster"
	"github.com/quorumdb/quorumdb/pkg/db"
)

func main() {
	logger := log.New(os.Stdout, "[quorumdb] ", log.LstdFlags|log.Lmsgprefix)

	cfg, err := loadEffectiveConfig()
	if err != nil {
		logger.Fatalf("failed to load configuration: %v", err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		logger.Fatalf("failed to create data directory %q: %v", cfg.DataDir, err)
	}

	dbPath := filepath.Join(cfg.DataDir, "quorum.db")
	store, err := db.Open(dbPath)
	if err != nil {
		logger.Fatalf("failed to open database: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil && !errors.Is(err, db.ErrDatabaseClosed) {
			logger.Printf("warning: database close error: %v", err)
		}
	}()

	fsm := cluster.NewFSM(store)
	node, err := cluster.StartNode(cluster.Config{
		NodeID:            cfg.NodeID,
		RaftAddr:          cfg.RaftAddr,
		RaftAdvertise:     cfg.RaftAdvertise,
		HTTPAdvertise:     cfg.HTTPAdvertise,
		DataDir:           cfg.DataDir,
		Bootstrap:         cfg.Bootstrap,
		SnapshotInterval:  cfg.SnapshotInterval,
		SnapshotThreshold: cfg.SnapshotThreshold,
		LogOutput:         os.Stderr,
	}, fsm)
	if err != nil {
		logger.Fatalf("failed to start raft node: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if cfg.Bootstrap {
		go func() {
			if _, _, err := node.WaitForLeader(15 * time.Second); err == nil && node.IsLeader() {
				if err := node.RegisterSelfHTTPAddr(5 * time.Second); err != nil {
					logger.Printf("warning: failed to register self HTTP address: %v", err)
				}
			}
		}()
	} else if len(cfg.Seeds) > 0 {
		go joinCluster(ctx, logger, cfg.Seeds, cfg.NodeID, node.LocalRaftAddr(), cfg.HTTPAdvertise)
	}

	srv := api.New(node, store).WithTimeouts(cfg.BarrierTimeout, cfg.ApplyTimeout)
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("listening http=%s (advertise=%s) raft=%s node_id=%s bootstrap=%t",
			cfg.HTTPAddr, cfg.HTTPAdvertise, node.LocalRaftAddr(), cfg.NodeID, cfg.Bootstrap)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Printf("shutdown signal received, draining HTTP and Raft...")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Printf("http shutdown error: %v", err)
		}
		if err := node.Shutdown(); err != nil {
			logger.Printf("raft shutdown error: %v", err)
		}
	case err := <-errCh:
		if err != nil {
			logger.Fatalf("http server error: %v", err)
		}
	}
}
