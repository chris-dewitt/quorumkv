# Why every read enters the log

HTTP handlers submit JSON commands through Raft Apply. The state machine alone accesses the map during command execution. A PUT replaces a value. A GET returns the value and presence bit at its own committed position. The handler waits for the application result. No local leader flag or status response authorizes a read.

This gives a single order for successful operations under Raft's crash-fault assumptions. A GET invoked after a successful PUT must be ordered after that write. A former leader isolated before the GET cannot commit it alone. The price is quorum latency, durable log traffic and snapshot pressure even for reads. The tests exercise failover, not a formal proof of linearizability.

## Persistence and failure boundaries

Each node uses its loopback Raft address as its immutable voter ID. The identity file guards against accidentally changing ports. Raft manages terms, votes, log matching, elections, commitment and catch-up. The Bolt adapter uses default synchronous storage for logs and stable metadata. Snapshots serialize an independent JSON copy of all rows and retain two snapshots. Recovery loads a snapshot when available and applies the committed suffix as consensus resumes. An entry on one disk alone is insufficient evidence of commitment.

Two of three voters can commit. A leader can fail after committing but before replying. The one-second Apply timeout bounds enqueue waiting. The handler also waits up to five seconds for completion. A timeout does not cancel consensus or the waiting goroutine. Retrying an overwrite may supersede another client's intervening write. No exactly-once guarantee.

Assumes trustworthy peers, functioning disks and eventual network progress. Loopback processes share a host failure domain. Tests use orderly Raft shutdown and do not simulate power loss, disk corruption or arbitrary partitions. Ctrl+C terminates the CLI without graceful HTTP draining. All values fit in RAM and snapshot creation temporarily duplicates data. No bound on aggregate request load.

## Next experiments

1. Add process-kill and network-partition tests with recorded client histories and checks for stale reads.
2. Compare logged reads against quorum verification plus an applied-index barrier under leadership changes.
3. Add controlled membership replacement, authenticated transport and request limits before considering remote deployment.
