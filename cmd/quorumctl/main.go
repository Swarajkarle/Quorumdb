package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/chzyer/readline"
	"github.com/quorumdb/quorumdb/pkg/client"
)

func main() {
	serverFlag := flag.String("server", "http://127.0.0.1:8081", "QuorumDB HTTP base URL")
	flag.Parse()

	c, err := client.New(*serverFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --server URL: %v\n", err)
		os.Exit(1)
	}

	args := flag.Args()
	if len(args) > 0 {
		if err := execCommand(c, args); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	runREPL(c)
}

func runREPL(c *client.Client) {
	fmt.Println("QuorumDB Interactive Shell (quorumctl)")
	fmt.Printf("Connected to: %s\n", c.BaseURL())
	fmt.Println("Type 'help' for commands, 'exit' to quit.")

	completer := readline.NewPrefixCompleter(
		readline.PcItem("get"),
		readline.PcItem("stale"),
		readline.PcItem("put"),
		readline.PcItem("delete"),
		readline.PcItem("scan"),
		readline.PcItem("cas"),
		readline.PcItem("status"),
		readline.PcItem("members"),
		readline.PcItem("join"),
		readline.PcItem("remove"),
		readline.PcItem("snapshot"),
		readline.PcItem("help"),
		readline.PcItem("exit"),
		readline.PcItem("quit"),
	)

	rl, err := readline.NewEx(&readline.Config{
		Prompt:          "quorumdb> ",
		HistoryFile:     "/tmp/.quorumctl_history",
		AutoComplete:    completer,
		InterruptPrompt: "^C",
		EOFPrompt:       "exit",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to initialize readline: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = rl.Close() }()

	for {
		line, err := rl.Readline()
		if err != nil {
			break
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}
		if parts[0] == "exit" || parts[0] == "quit" {
			fmt.Println("Goodbye.")
			return
		}
		if err := execCommand(c, parts); err != nil {
			fmt.Printf("Error: %v\n", err)
		}
	}
}

func execCommand(c *client.Client, parts []string) error {
	switch parts[0] {
	case "help":
		printHelp()
	case "get":
		if len(parts) != 2 {
			return fmt.Errorf("usage: get <key>")
		}
		val, err := c.Get(parts[1], false)
		if err != nil {
			return err
		}
		fmt.Println(val)
	case "stale":
		if len(parts) != 2 {
			return fmt.Errorf("usage: stale <key>")
		}
		val, err := c.Get(parts[1], true)
		if err != nil {
			return err
		}
		fmt.Println(val)
	case "put":
		if len(parts) < 3 {
			return fmt.Errorf("usage: put <key> <value>")
		}
		if err := c.Put(parts[1], strings.Join(parts[2:], " ")); err != nil {
			return err
		}
		fmt.Println("OK")
	case "delete":
		if len(parts) != 2 {
			return fmt.Errorf("usage: delete <key>")
		}
		if err := c.Delete(parts[1]); err != nil {
			return err
		}
		fmt.Println("OK")
	case "scan":
		prefix := ""
		if len(parts) >= 2 {
			prefix = parts[1]
		}
		items, err := c.Scan(prefix, "", "", 100, false)
		if err != nil {
			return err
		}
		for _, it := range items {
			fmt.Printf("%s = %s\n", it.Key, it.Value)
		}
		fmt.Printf("(%d items)\n", len(items))
	case "cas":
		if len(parts) < 4 {
			return fmt.Errorf("usage: cas <key> <expected> <new_value>")
		}
		if err := c.CompareAndSet(parts[1], parts[2], strings.Join(parts[3:], " "), false); err != nil {
			return err
		}
		fmt.Println("OK")
	case "status":
		st, err := c.Status()
		if err != nil {
			return err
		}
		printJSON(st)
	case "members":
		cfg, err := c.ClusterConfig()
		if err != nil {
			return err
		}
		printJSON(cfg)
	case "join":
		if len(parts) < 3 {
			return fmt.Errorf("usage: join <id> <raft_addr> [http_addr]")
		}
		httpAddr := ""
		if len(parts) >= 4 {
			httpAddr = parts[3]
		}
		if err := c.Join(parts[1], parts[2], httpAddr); err != nil {
			return err
		}
		fmt.Println("OK")
	case "remove":
		if len(parts) != 2 {
			return fmt.Errorf("usage: remove <id>")
		}
		if err := c.Remove(parts[1]); err != nil {
			return err
		}
		fmt.Println("OK")
	case "snapshot":
		if err := c.Snapshot(); err != nil {
			return err
		}
		fmt.Println("OK")
	default:
		return fmt.Errorf("unknown command %q (type 'help')", parts[0])
	}
	return nil
}

func printJSON(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

func printHelp() {
	fmt.Println("Available commands:")
	fmt.Println("  get <key>                       - Linearizable leader read")
	fmt.Println("  stale <key>                     - Eventually consistent local/follower read")
	fmt.Println("  put <key> <value>               - Replicated write")
	fmt.Println("  delete <key>                    - Replicated delete")
	fmt.Println("  scan [prefix]                   - Ordered key scan (optional prefix)")
	fmt.Println("  cas <key> <expected> <value>    - Atomic compare-and-set")
	fmt.Println("  status                          - Node and Raft status")
	fmt.Println("  members                         - Cluster membership configuration")
	fmt.Println("  join <id> <raft_addr> [http]    - Add voting member to cluster")
	fmt.Println("  remove <id>                     - Remove member from cluster")
	fmt.Println("  snapshot                        - Trigger Raft snapshot")
	fmt.Println("  help                            - Show this help")
	fmt.Println("  exit, quit                      - Exit shell")
}
