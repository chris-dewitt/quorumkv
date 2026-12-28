package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type command struct {
	Key, Value string
	Write      bool
}
type result struct {
	value string
	found bool
}
type machine struct{ rows map[string]string }

func (m *machine) Apply(l *raft.Log) interface{} {
	var c command
	if e := json.Unmarshal(l.Data, &c); e != nil {
		panic(e)
	}
	if c.Write {
		m.rows[c.Key] = c.Value
	}
	v, ok := m.rows[c.Key]
	return result{v, ok}
}

type snapshot []byte

func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	b, e := json.Marshal(m.rows)
	return snapshot(b), e
}
func (s snapshot) Persist(out raft.SnapshotSink) error {
	if _, e := out.Write(s); e != nil {
		out.Cancel()
		return e
	}
	return out.Close()
}
func (snapshot) Release() {}
func (m *machine) Restore(r io.ReadCloser) error {
	defer r.Close()
	var rows map[string]string
	b, e := io.ReadAll(r)
	if e != nil {
		return e
	}
	if e = json.Unmarshal(b, &rows); e != nil {
		return e
	}
	if rows == nil {
		return fmt.Errorf("empty snapshot")
	}
	m.rows = rows
	return nil
}

type node struct {
	r     *raft.Raft
	store *bolt.BoltStore
	tr    *raft.NetworkTransport
}

func (n *node) close() {
	if n.r != nil {
		n.r.Shutdown().Error()
	}
	if n.tr != nil {
		n.tr.Close()
	}
	if n.store != nil {
		n.store.Close()
	}
}
func address(port int) string { return "127.0.0.1:" + strconv.Itoa(port) }
func start(dir string, port int, bootstrap string) (*node, error) {
	if port < 1 || port > 65535 || dir == "" {
		return nil, fmt.Errorf("provide -dir and -raft port")
	}
	addr := address(port)
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(addr)
	cfg.LogLevel = "WARN"
	var cluster raft.Configuration
	if bootstrap != "" {
		seen := map[int]bool{}
		for _, s := range strings.Split(bootstrap, ",") {
			p, e := strconv.Atoi(s)
			if e != nil || p < 1 || p > 65535 || seen[p] {
				return nil, fmt.Errorf("invalid voter port %q", s)
			}
			seen[p] = true
			cluster.Servers = append(cluster.Servers, raft.Server{ID: raft.ServerID(address(p)), Address: raft.ServerAddress(address(p)), Suffrage: raft.Voter})
		}
		if len(seen) != 3 || string(cluster.Servers[0].ID) != addr {
			return nil, fmt.Errorf("bootstrap only on first of three distinct voters")
		}
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	id := filepath.Join(dir, "identity")
	b, e := os.ReadFile(id)
	if os.IsNotExist(e) {
		if e = os.WriteFile(id, []byte(addr), 0600); e != nil {
			return nil, e
		}
	} else if e != nil {
		return nil, e
	} else if string(b) != addr {
		return nil, fmt.Errorf("wrong Raft port for directory")
	}
	n := new(node)
	ready := false
	defer func() {
		if !ready {
			n.close()
		}
	}()
	n.tr, e = raft.NewTCPTransport(addr, nil, 3, time.Second, os.Stderr)
	if e != nil {
		return nil, e
	}
	n.store, e = bolt.NewBoltStore(filepath.Join(dir, "raft.db"))
	if e != nil {
		return nil, e
	}
	snaps, e := raft.NewFileSnapshotStore(dir, 2, os.Stderr)
	if e != nil {
		return nil, e
	}
	if bootstrap != "" {
		if e = raft.BootstrapCluster(cfg, n.store, n.store, snaps, n.tr, cluster); e != nil {
			return nil, e
		}
	}
	n.r, e = raft.NewRaft(cfg, &machine{make(map[string]string)}, n.store, n.store, snaps, n.tr)
	if e != nil {
		return nil, e
	}
	ready = true
	return n, nil
}

func (n *node) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Path == "/status" && r.Method == "GET" {
		fmt.Fprintf(w, "%s leader=%s", n.r.State(), n.r.Leader())
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/kv/")
	if !ok || len(key) == 0 || len(key) > 128 || strings.Contains(key, "/") || !utf8.ValidString(key) {
		http.Error(w, "expected /kv/<key>", 400)
		return
	}
	c := command{Key: key}
	switch r.Method {
	case "PUT":
		b, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
		if e != nil || !utf8.Valid(b) {
			http.Error(w, "expected UTF-8 up to 65536 bytes", 400)
			return
		}
		c.Write = true
		c.Value = string(b)
	case "GET":
	default:
		http.Error(w, "use GET or PUT", 405)
		return
	}
	b, _ := json.Marshal(c)
	f := n.r.Apply(b, time.Second)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case e := <-done:
		if e != nil {
			http.Error(w, fmt.Sprintf("%v, Raft leader=%s", e, n.r.Leader()), 503)
			return
		}
	case <-time.After(5 * time.Second):
		http.Error(w, "commit timeout, outcome unknown", 503)
		return
	}
	v := f.Response().(result)
	if !v.found {
		http.Error(w, "missing key", 404)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, v.value)
}

func serve() error {
	dir := flag.String("dir", "", "unique state directory")
	port := flag.Int("raft", 0, "local Raft port")
	api := flag.Int("http", 0, "local API port")
	boot := flag.String("bootstrap", "", "first node once only: three comma-separated Raft ports")
	flag.Parse()
	if *api < 1 || *api > 65535 {
		return fmt.Errorf("provide -http port")
	}
	n, e := start(*dir, *port, *boot)
	if e != nil {
		return e
	}
	defer n.close()
	server := http.Server{Addr: address(*api), Handler: n, ReadHeaderTimeout: 5 * time.Second}
	return server.ListenAndServe()
}
func main() {
	if e := serve(); e != nil {
		log.Fatal(e)
	}
}
