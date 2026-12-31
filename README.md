# quorumkv

[Technical specification and code walkthrough](TECHNICAL_SPEC.md)

A fixed three-voter cluster on loopback. HashiCorp Raft runs elections and replicates commands over TCP. A Go state machine applies committed commands to a map. Bolt stores the Raft log and stable state. File snapshots checkpoint the map.

## Setup and verification

Use Go 1.27.5 and a writable local disk. Commands use PowerShell from this repository. The binary name below targets Windows. Leave CGO disabled for these pure Go builds.

~~~powershell
$env:CGO_ENABLED = '0'
go mod download
go build .
go test -count=1 -timeout 90s ./...
go vet ./...
gofmt -l .
go test -run '^$' -bench . -benchmem -benchtime=100x
~~~

First build needs access to Go modules. Each process needs its own directory and two available ports. Use fresh directories for a new cluster. Run these in separate PowerShell windows from the repository, one command per window.

~~~powershell
.\quorumkv.exe -dir data/b -raft 7102 -http 8102
.\quorumkv.exe -dir data/c -raft 7103 -http 8103
.\quorumkv.exe -dir data/a -raft 7101 -http 8101 -bootstrap 7101,7102,7103
~~~

B and C wait for the initial configuration, so early warnings about missing peers are expected. Only A seeds membership, once. Its list includes all voters. B and C join through replication. No dynamic join API. Never bootstrap multiple nodes or reuse directories from another cluster.

In another window run the following after election. Repeat the first command if no Leader appears.

~~~powershell
8101..8103 | ForEach-Object { "$_ $(curl.exe -s http://127.0.0.1:$_/status)" }
$port = 8101   # replace with the HTTP port marked Leader
curl.exe -i -X PUT --data-binary "blue" "http://127.0.0.1:$port/kv/color"
curl.exe -i "http://127.0.0.1:$port/kv/color"
~~~

GET /status reports local role and a possibly stale leader **Raft** address. Use the matching HTTP port for data. PUT /kv/key replaces the value with the raw UTF-8 body (0 to 65536 bytes). GET /kv/key reads it. Keys are one decoded UTF-8 path segment of 1 to 128 bytes. Both return 200 with the raw value. Missing keys return 404 after consensus. Invalid input returns 400, unsupported data methods 405. Followers, elections and unavailable consensus return 503 for valid data requests. Check status again. A failed PUT can still commit.

## Failover and restart

Stop the leader with Ctrl+C. Find the new leader and repeat GET through its HTTP port. Restart the stopped node with its original flags **omitting -bootstrap**. For A use the command below. B and C reuse their original commands.

~~~powershell
.\quorumkv.exe -dir data/a -raft 7101 -http 8101
~~~

Stopping two prevents new commits. Restart at least two intact nodes to restore availability. Never clear state to fix an election.

## Evidence and limits

TestCluster runs independent Raft instances in one process with real TCP, temporary disks and HTTP test servers. It stops the leader, verifies the old value on the new leader, rejoins the old node, forces snapshots, writes again, restarts all nodes and checks majority loss. BenchmarkPut times serial HTTP overwrites of one key on a live trio, including client overhead. Elections and teardown are outside the timed loop.

Local educational use only. No authentication, TLS, transactions, multi-region support, automatic repair or protection from malicious peers. Read [design](DESIGN.md) before interpreting results.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

This project's own source is Apache-2.0. It builds on HashiCorp Raft and
raft-boltdb, which are Mozilla Public License 2.0, and bbolt, which is MIT;
those keep their own terms.
