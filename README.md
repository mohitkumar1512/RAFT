# Raft Consensus Algorithm Implementation

A complete implementation of the **Raft consensus algorithm** in Go, designed for building fault-tolerant distributed systems. This implementation provides leader election, log replication, and safety guarantees for distributed state machines.

## Overview

Raft is a consensus algorithm that solves the problem of getting multiple servers to agree on a series of commands, even in the face of failures. This implementation follows the [Raft paper](https://raft.github.io/) specification and includes:

- **Leader Election**: Automatic election of a leader using timeouts and voting
- **Log Replication**: Safe replication of commands across the cluster
- **Safety**: Guarantees that committed entries are never lost or overwritten
- **Persistence**: State survives server crashes and restarts

## Project Structure

```
RAFT/
├── raft/                 # Core Raft consensus engine
│   ├── raft.go          # Main Raft implementation
│   ├── config.go        # Test configuration and utilities
│   ├── persister.go     # Persistent state storage
│   ├── util.go          # Debugging utilities
│   └── test_test.go     # Comprehensive test suite
├── labrpc/              # RPC framework for inter-process communication
│   ├── labrpc.go        # RPC implementation
│   └── test_test.go     # RPC tests
├── kvraft/              # Key-value service built on Raft
├── go.mod              # Go module definition
└── README.md           # This file
```

## Key Components

### Core Data Structures

#### Raft Server (`Raft` struct)
- **Election State**: `term`, `votedFor`, `leaderSelected`, `numVotes`
- **Log State**: `logEntries`, `lastLogIndex`, `lastApplied`, `commitIndex`
- **Leader State**: `leaderId`, `stopListening`, `termFlag`
- **RPC Communication**: `peers`, `applyCh`
- **Persistence**: `persister`

#### RPC Structures
- **RequestVoteArgs/RequestVoteReply**: Used for leader election
- **AppendEntryArgs/AppendEntryReply**: Used for log replication and heartbeats
- **ApplyMsg**: Signals application to apply committed entries

### Main Goroutines

1. **heartBeatListener()**: Monitors election timeout and applies committed entries
2. **electionInitiate()**: Manages the election process when leader fails
3. **appendEntrySender()**: Periodically sends heartbeats and manages log replication
4. **applyEntries()**: Broadcasts log entries to followers

## Algorithm Flow

### Leader Election Process
1. Follower timeout → starts election
2. Candidate increments term and votes for itself
3. Sends RequestVote RPCs to all peers
4. Becomes leader if it receives majority votes
5. Resets timeout and begins sending heartbeats

### Log Replication
1. Leader receives new command via `Start()`
2. Appends entry to its log
3. Sends AppendEntry RPC to all followers
4. Waits for majority acknowledgment
5. Commits and applies entry to state machine
6. Followers apply after leader announces commitment

### Safety Properties
- **Election Safety**: Only one leader per term
- **Leader Append-Only**: Leader never overwrites/deletes entries
- **Log Matching**: If logs match at index, they match before it
- **Committed Entries**: Committed entries never lost or overwritten

## Building and Running

### Prerequisites
- Go 1.25 or later

### Installation
```bash
cd /path/to/Assignment4_Code
go mod download
```

### Running Tests
```bash
# Run all tests
cd raft
go test -v

# Run specific test
go test -run TestBasicAgree -v

# Run with timeout
go test -timeout 100s
```

### Example Tests Included
- **TestInitialElection**: Verifies leader election works
- **TestReElection**: Tests election after leader failure
- **TestBasicAgree**: Validates basic log replication
- **TestFailAgree**: Tests agreement with follower failures
- **TestFailNoAgree**: Ensures no progress without majority
- **TestConcurrentStarts**: Handles multiple concurrent commands
- **TestRejoin**: Tests re-joining partitioned servers
- **TestBackup**: Verifies log backup on conflicts
- **TestCount**: Validates RPC efficiency

## Configuration

### Timing Parameters
- **Election Timeout**: 400-600 milliseconds (randomized)
- **Heartbeat Interval**: 150 milliseconds
- **RPC Timeout**: 5 millisecond checks

These values balance responsiveness with RPC efficiency and are tuned for the test environment.

## API Reference

### Creating a Raft Server
```go
peers := []*labrpc.ClientEnd{...}    // RPC endpoints for all servers
me := 0                               // This server's index
persister := &Persister{}             // Persistent state storage
applyCh := make(chan ApplyMsg)        // Channel for applying entries

rf := Make(peers, me, persister, applyCh)
```

### Starting Agreement on a New Entry
```go
command := "set x 100"
index, term, isLeader := rf.Start(command)
// index: where entry will appear if committed (-1 if not leader)
// term: current term
// isLeader: whether this server believes it's the leader
```

### Getting Current State
```go
term, isLeader := rf.GetState()
// term: current term
// isLeader: whether this server believes it's the leader
```

### Receiving Applied Entries
```go
for msg := range applyCh {
    // Apply msg.Command to state machine
    // msg.Index: position in log
    // msg.Command: the command to apply
}
```

## Design Decisions

### Complete Log Sending
The implementation sends the entire log with each AppendEntry RPC rather than tracking per-follower `nextIndex[]`. This simplifies the implementation at the cost of higher bandwidth but works well for the assignment's test scenarios.

### Persistent State
The following state is persisted to survive crashes:
- Current term
- Log entries
- Voted-for information
- Last applied index

### Flag-Based Synchronization
- `termFlag`: Indicates new entry to be replicated
- `followerFlag`: Indicates follower should apply entries
- `stopListening`: Prevents overlapping elections
- `leaderSelected`: Tracks whether leader exists for current term

## Performance Characteristics

- **Time to Detect Failure**: ~200-600ms (election timeout)
- **Time to Replicate**: ~15-20ms (single heartbeat)
- **Log Storage**: O(number of commands)
- **RPC Efficiency**: ~3 RPCs per second when idle

## Known Limitations and Future Enhancements

1. **No Snapshotting**: Large logs could consume memory; snapshotting would fix this
2. **No Per-Follower Tracking**: Leader sends complete log instead of incremental updates
3. **Simple Timeout Logic**: Could use exponential backoff for rejections
4. **No Leadership Transfer**: Graceful shutdown not optimized
5. **No Asymmetric Network Handling**: Assumes reasonably reliable network

## Testing

The implementation includes comprehensive tests covering:
- Basic consensus under normal conditions
- Leader failure and re-election
- Follower failures and recovery
- Network partitions
- Concurrent command submissions
- Edge cases and race conditions

All tests pass with the current implementation and validate correctness of the algorithm.

## References

- [Raft Consensus Algorithm Paper](https://raft.github.io/raft.pdf)
- [Raft Visualization](https://raft.github.io/)
- [Extended Raft FAQ](https://raft.github.io/raftpaper/raft-extended.pdf)

## License

This is an educational implementation created as part of a distributed systems course.

## Author

Mohit Kumar
