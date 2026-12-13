package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"shalekv/internal/storage"
)

func main() {
	dir := flag.String("dir", "./data", "database directory")
	memMB := flag.Int("memtable", 4, "memtable size in MiB")
	cacheMB := flag.Int("cache", 8, "block cache size in MiB")
	syncMode := flag.String("sync", "interval", "WAL sync mode: always|interval|never")
	syncWindow := flag.Duration("sync-window", 0, "group-commit wait window before fsync (e.g. 500us)")
	addr := flag.String("addr", "127.0.0.1:6379", "RESP listen address for the serve command")
	raftID := flag.Uint64("raft-id", 0, "Raft node ID; 0 disables Raft mode")
	raftListen := flag.String("raft-listen", "", "Raft TCP listen address (default: peers[self])")
	raftPeers := flag.String("raft-peers", "", "comma-separated peers, e.g. 1=127.0.0.1:7001,2=127.0.0.1:7002")
	raftDir := flag.String("raft-dir", "", "Raft state dir (default: <dir>/raft)")
	raftTick := flag.Duration("raft-tick", 50*time.Millisecond, "Raft tick interval")
	raftSnapThreshold := flag.Uint64("raft-snapshot-threshold", 0, "auto snapshot every N applied entries; 0 disables")
	flag.Parse()

	opts := storage.Options{
		Dir:               *dir,
		MemTableSize:      *memMB << 20,
		BlockCacheSize:    int64(*cacheMB) << 20,
		SyncMode:          parseSyncMode(*syncMode),
		SyncInterval:      time.Second,
		GroupCommitWindow: *syncWindow,
	}
	db, err := storage.Open(opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer func() {
		if err := db.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "close:", err)
		}
	}()

	args := flag.Args()
	if len(args) > 0 && strings.EqualFold(args[0], "serve") {
		if len(args) != 1 {
			fmt.Fprintln(os.Stderr, "usage: shalekv [flags] serve")
			os.Exit(2)
		}
		if *raftID > 0 {
			if err := serveRaft(db, *addr, raftServeOptions{
				ID:                *raftID,
				Listen:            *raftListen,
				Peers:             *raftPeers,
				Dir:               *raftDir,
				DataDir:           *dir,
				Tick:              *raftTick,
				SnapshotThreshold: *raftSnapThreshold,
			}); err != nil {
				fmt.Fprintln(os.Stderr, "serve raft:", err)
				os.Exit(1)
			}
			return
		}
		if err := serve(db, *addr); err != nil {
			fmt.Fprintln(os.Stderr, "serve:", err)
			os.Exit(1)
		}
		return
	}
	if len(args) > 0 {
		if err := run(db, args); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	repl(db)
}

func parseSyncMode(s string) storage.SyncMode {
	switch strings.ToLower(s) {
	case "always":
		return storage.SyncAlways
	case "never":
		return storage.SyncNever
	default:
		return storage.SyncInterval
	}
}

func run(db *storage.Engine, args []string) error {
	cmd := strings.ToLower(args[0])
	rest := args[1:]
	switch cmd {
	case "put":
		if len(rest) < 2 {
			return fmt.Errorf("usage: put <key> <value>")
		}
		key := rest[0]
		value := strings.Join(rest[1:], " ")
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			return err
		}
		fmt.Println("OK")
	case "putttl":
		if len(rest) < 3 {
			return fmt.Errorf("usage: putttl <key> <value> <duration>")
		}
		ttl, err := time.ParseDuration(rest[2])
		if err != nil {
			return fmt.Errorf("bad duration: %v", err)
		}
		if err := db.PutWithTTL([]byte(rest[0]), []byte(rest[1]), ttl); err != nil {
			return err
		}
		fmt.Println("OK")
	case "get":
		if len(rest) != 1 {
			return fmt.Errorf("usage: get <key>")
		}
		v, err := db.Get([]byte(rest[0]))
		if err == storage.ErrNotFound {
			fmt.Println("(nil)")
			return nil
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s\n", v)
	case "del", "delete":
		if len(rest) != 1 {
			return fmt.Errorf("usage: del <key>")
		}
		if err := db.Delete([]byte(rest[0])); err != nil {
			return err
		}
		fmt.Println("OK")
	case "cas":
		if len(rest) != 3 {
			return fmt.Errorf("usage: cas <key> <expected|-> <new>")
		}
		var expected []byte
		if rest[1] != "-" {
			expected = []byte(rest[1])
		}
		ok, err := db.CAS([]byte(rest[0]), expected, []byte(rest[2]))
		if err != nil {
			return err
		}
		if ok {
			fmt.Println("OK")
		} else {
			fmt.Println("(mismatch)")
		}
	case "scan":
		if len(rest) > 2 {
			return fmt.Errorf("usage: scan [start] [end]")
		}
		var start, end []byte
		if len(rest) >= 1 {
			start = []byte(rest[0])
		}
		if len(rest) == 2 {
			end = []byte(rest[1])
		}
		it, err := db.Scan(start, end)
		if err != nil {
			return err
		}
		defer it.Close()
		for ; it.Valid(); it.Next() {
			fmt.Printf("%s\t%s\n", it.Key(), it.Value())
		}
	case "stats":
		data, _ := json.MarshalIndent(db.Stats(), "", "  ")
		fmt.Println(string(data))
	case "sync":
		if err := db.Sync(); err != nil {
			return err
		}
		fmt.Println("OK")
	case "flush":
		if err := db.Flush(); err != nil {
			return err
		}
		fmt.Println("OK")
	case "compact":
		if err := db.Compact(); err != nil {
			return err
		}
		fmt.Println("OK")
	case "help":
		printHelp()
	default:
		return fmt.Errorf("unknown command %q (try help)", cmd)
	}
	return nil
}

func repl(db *storage.Engine) {
	fmt.Println("shalekv LSM shell. Type 'help' for commands, 'quit' to exit.")
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("shalekv> ")
		if !scanner.Scan() {
			fmt.Println()
			return
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		cmd, rest := splitCommand(line)
		switch strings.ToLower(cmd) {
		case "quit", "exit":
			return
		case "help":
			printHelp()
			continue
		}
		args := []string{cmd}
		if rest != "" {
			args = append(args, strings.Fields(rest)...)
		}
		// put/putttl 的 value 可能包含空格，这里只按第一个空格切分，
		// 与 run() 里的 strings.Join(rest[1:], " ") 对应。
		if strings.EqualFold(cmd, "put") {
			fields := strings.SplitN(rest, " ", 2)
			if len(fields) < 2 {
				fmt.Println("usage: put <key> <value>")
				continue
			}
			args = []string{"put", fields[0], fields[1]}
		}
		if err := run(db, args); err != nil {
			fmt.Println("error:", err)
		}
	}
}

func splitCommand(line string) (cmd, rest string) {
	line = strings.TrimSpace(line)
	if i := strings.IndexByte(line, ' '); i >= 0 {
		return line[:i], strings.TrimSpace(line[i+1:])
	}
	return line, ""
}

func printHelp() {
	fmt.Println(`commands:
  serve                      start the RESP server on -addr
  put <key> <value>          insert/overwrite
  putttl <key> <value> <dur> insert with TTL, e.g. 30s
  get <key>                  read
  del <key>                  delete
  cas <key> <expected|-> <new>  compare-and-swap; '-' means absent
  scan [start] [end]         ordered range scan, end exclusive
  stats                      engine statistics
  sync                       fsync the current WAL
  flush                      freeze memtable and flush to L0
  compact                    run compaction until balanced
  help                       this message
  quit                       exit`)
}
