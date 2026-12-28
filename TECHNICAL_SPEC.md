# quorumkv | Technical specification

**What has to happen before I can safely return a value?**

Suppose I write `blue` to node A, get a successful response, and immediately stop A. A read through the next leader should still find `blue` unless another write superseded it. A second question is just as important. If only A survives, should A return the value from its local map? I chose to make the read fail when I cannot establish its place in the committed history.

[Start three nodes](README.md) · [Design notes](DESIGN.md) · [Server](main.go) · [Integration tests](main_test.go) · [Dependencies](go.mod)

| Property | Contract I implement |
|---|---|
| Membership | Three fixed voting servers, all bound to IPv4 loopback |
| Quorum | Two voters for progress once a leader is established |
| Client operations | Single-key PUT and GET over HTTP, plus local status |
| Data model | UTF-8 strings, one current value per key, no delete or expiry |
| Successful data responses | Wait for Raft application, including a GET that finds no key |
| Persistence | Per-node Bolt store, file snapshots and an address identity file |
| Failure model | Trusted processes that can stop, restart or lose communication. Progress requires a connected majority and eventual leader stability. |

## 1. What I own and what the libraries own

I use Go's HTTP server for concurrent requests and HashiCorp Raft v1.7.3 for elections, log replication, voting, commitment and peer catch-up. My code defines the replicated commands, deterministic state transitions, snapshot format, startup rules and client-visible errors. I use raft-boltdb/v2 v2.3.0 to satisfy Raft's persistent log and stable storage interfaces.

~~~text
Client ── HTTP ──> node.ServeHTTP ──> Raft.Apply ──> replicated log
                                        │               │
                                  future waits     quorum commits
                                        │               ↓
Client <── HTTP ── result <──────────────┴────── machine.Apply
~~~

Two calls named `Apply` do different jobs. `n.r.Apply` proposes a command and returns a future. `machine.Apply` is the callback Raft invokes when it applies a committed command. I keep HTTP handlers away from the map. Otherwise a handler could bypass consensus or observe state concurrently with a change.

## 2. From command-line flags to a cluster

In `serve` I parse the directory, Raft port, HTTP port and optional bootstrap list. The HTTP listener has a five-second header timeout. The Raft address is also the stable voter ID. This keeps a local demo simple but ties each member's identity to a specific port.

| Node | Directory | Raft port | HTTP port | First launch |
|---|---|---:|---:|---|
| B | data/b | 7102 | 8102 | Wait for configuration |
| C | data/c | 7103 | 8103 | Wait for configuration |
| A | data/a | 7101 | 8101 | Supply `-bootstrap 7101,7102,7103` once |

In `start` I validate each distinct port and create voter entries in the given order. The following guard means the submitting node must head its own list.

[main.go, lines 110–112](main.go#L110-L112)

~~~go
if len(seen) != 3 || string(cluster.Servers[0].ID) != addr {
	return nil, fmt.Errorf("bootstrap only on first of three distinct voters")
}
~~~

I seed a single three-voter configuration. An empty bootstrap flag never creates a standalone cluster. The peers receive configuration through Raft replication. A just-started follower can warn about having no known peers while it waits. I rely on the operator to bootstrap exactly once. The local guard cannot detect another fresh directory supplied with a differently ordered list.

Each directory gets an `identity` file. If the saved address and requested address disagree, startup stops. I leave all bootstrap flags off on restart. The HTTP port can change independently. There is no automatic cluster discovery or general membership replacement.

[main.go, lines 135–146](main.go#L135-L146)

~~~go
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
~~~

The transport takes a pool limit of three and a one-second network timeout. The snapshot store retains two snapshots. I pass the same Bolt handle twice because it implements two interfaces, one for indexed log entries and one for stable consensus metadata such as the current term and vote.

[main.go, lines 152–157](main.go#L152-L157)

~~~go
n.r, e = raft.NewRaft(cfg, &machine{make(map[string]string)}, n.store, n.store, snaps, n.tr)
if e != nil {
	return nil, e
}
ready = true
return n, nil
~~~

A deferred cleanup in `start` releases resources if construction fails. On normal shutdown `node.close` asks Raft to stop first, then closes the transport and storage. The tests call that path explicitly. The CLI does not install a signal handler, so Ctrl+C can terminate it without graceful HTTP draining.

## 3. The lifecycle of PUT /kv/color

I use this request against the current leader's HTTP port. The example assumes the leader is listening on 8101.

~~~powershell
curl.exe -i -X PUT --data-binary "blue" http://127.0.0.1:8101/kv/color
curl.exe -i http://127.0.0.1:8101/kv/color
~~~

1. `ServeHTTP` disables response caching. GET /status is a separate local observation that can be stale. Its leader address is a Raft endpoint.
2. I strip `/kv/` from the decoded path. I require a single nonempty segment of up to 128 UTF-8 bytes. A slash inside the key fails validation.
3. For PUT, `http.MaxBytesReader` limits the body to 65,536 bytes before I read it. I reject invalid UTF-8. An empty body is a valid value.
4. I serialize a typed command. The caller supplies raw value bytes. JSON is the internal log representation.

~~~json
{"Key":"color","Value":"blue","Write":true}
~~~

5. I submit the command and wait for application. When a leader commits an entry, each replica applies the command in the same log order. The leader can respond before every follower has caught up.

[main.go, lines 30–40](main.go#L30-L40)

~~~go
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
~~~

The state transition depends only on the prior map and command. I avoid clocks, random choices and external calls here. A PUT assigns the new value, then both operations return the same lookup result. The presence bit distinguishes empty text from a missing key. I treat undecodable committed JSON as a fatal internal error. Changing this encoding would require a compatibility plan for older logs.

## 4. Why I replicate reads

I represent GET as a command with `Write=false`. It observes the map at its own position in the committed sequence. If an earlier PUT returned before a GET began, Raft's committed prefix must include that write when the GET applies. A competing later write can change the answer. The ordering gives me a way to explain successful reads even across leadership changes.

A local role check alone could be stale. For example, A might still consider itself leader while B and C elect B and accept a new write. A cannot commit a fresh GET in isolation. This is why I pay for a log entry on every read. It consumes replication bandwidth and persistent log space even though GET leaves the logical map unchanged.

[main.go, lines 186–200](main.go#L186-L200)

~~~go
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
~~~

The one-second argument bounds the attempt to enqueue. The five-second timer starts after `Apply` returns a future. These are separate waits. A goroutine receives the eventual error and sends it through a channel with room for one result. If the HTTP timer fires first, that goroutine can still send when the future resolves. The timer cannot cancel an outstanding command or force a stalled future to resolve.

| HTTP outcome | What the caller knows |
|---|---|
| 200 | The returned plain text came from the applied command. |
| 404 | An ordered GET found the key absent. |
| 400 / 405 | Malformed key or body, failed body read, or unsupported method on a valid data path. |
| 503 | The node could not confirm completion. Check leadership and treat an uncertain PUT carefully. |

For example, I can lose the response to a committed PUT of `blue`. If another client writes `red`, blindly retrying my original PUT could overwrite `red`. A repeated assignment is only harmless when no conflicting write intervenes. I provide no request IDs, compare-and-swap or exactly-once semantics.

## 5. Durable state, snapshots and restart

I keep the hot map in RAM. Consensus state and log entries live in `raft.db` using the adapter's default synchronous storage behavior. A durable entry on one node can still be uncommitted. I let Raft determine the committed prefix during recovery.

[main.go, lines 44–55](main.go#L44-L55)

~~~go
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
~~~

`Snapshot` serializes the map into independent bytes before returning. Later writes cannot change those bytes while `Persist` writes the snapshot sink. On a write failure I cancel the sink. On success I close it to finalize. `Release` has no external resources to release.

`Restore` reads and decodes the snapshot into a fresh map, rejects JSON null, then swaps it into the machine. Decoding into a fresh map prevents old keys from surviving by accident. An empty JSON object is valid. Subsequent committed entries take the state beyond the snapshot. The snapshot and restore paths need extra RAM proportional to the encoded data, and serialization can stall state machine work.

## 6. How I test failure and recovery

[main_test.go, lines 92–104](main_test.go#L92-L104)

~~~go
func TestCluster(t *testing.T) {
	g := setup(t)
	a := g.leader(t)
	g.request(t, a, "GET", "", 404)
	g.request(t, (a+1)%3, "GET", "", 503)
	g.request(t, a, "PUT", "one", 200)
	g.stop(a)
	b := g.leader(t)
	if g.request(t, b, "GET", "", 200) != "one" {
		t.Fatal("lost committed value")
	}
	g.request(t, b, "PUT", "two", 200)
	g.launch(t, a, "")
~~~

`setup` reserves temporary loopback ports, releases them for the Raft listeners and creates three temporary directories. There is a small port reuse race between release and bind. I wrap each node in an HTTP test server. The leader helper polls for up to 15 seconds and calls `VerifyLeader`. The application itself uses logged reads. The test helper uses verification only to choose a target.

The test continues by waiting for each node's applied index to reach a target, requesting a snapshot on each, and then writing `three`. That final write matters because a successful restart must include data newer than the forced snapshots.

[main_test.go, lines 118–132](main_test.go#L118-L132)

~~~go
g.request(t, b, "PUT", "three", 200)
for i := range g.nodes {
	g.stop(i)
}
for i := range g.nodes {
	g.launch(t, i, "")
}
c := g.leader(t)
if g.request(t, c, "GET", "", 200) != "three" {
	t.Fatal("restart lost log after snapshot")
}
g.stop((c + 1) % 3)
g.stop((c + 2) % 3)
g.request(t, c, "GET", "", 503)
g.request(t, c, "PUT", "four", 503)
~~~

I shut down the HTTP servers and Raft nodes before Go removes their temporary directories. Windows can hold a Bolt file open until its handle closes. Registering cleanup after the directories are created makes node shutdown run first under Go's last-in, first-out cleanup order.

~~~powershell
go test -run '^TestCluster$' -count=3 -timeout 120s -v
go test -run '^TestBootstrap$' -count=1
go vet ./...
go test -run '^$' -bench '^BenchmarkPut$' -benchmem -benchtime=100x
~~~

`TestBootstrap` exercises invalid membership lists. `BenchmarkPut` performs serial HTTP overwrites of one key against a live trio, including the HTTP client and replication. It excludes setup and election. The integration tests share a process and host. They exercise orderly stops, failover and restart. They do not establish correctness for every partition schedule, damaged disk or abrupt power loss.

My next test would isolate an old leader while the other pair accepts a write and capture the timing of overlapping client requests. I would keep logged reads as the reference when evaluating a faster read path. Before exposing the service beyond loopback I would also need authenticated peers, client access control, transport encryption and bounded request concurrency.
