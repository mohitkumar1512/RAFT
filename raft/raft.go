package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"encoding/gob"
	"RAFT/labrpc"
	"math/rand"
	"sync"
	"time"
)

// as each Raft peer becomes aware that successive log Entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make().
type ApplyMsg struct {
	Index       int
	Command     interface{}
	UseSnapshot bool   // ignore for Assignment2; only used in Assignment3
	Snapshot    []byte // ignore for Assignment2; only used in Assignment3
}

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu                  sync.Mutex
	peers               []*labrpc.ClientEnd
	persister           *Persister
	me                  int  // index into peers[]
	term                int  // current term
	votedFor            int  // candidateId that received vote in current term
	electionTimeout     int  // election timeout in milliseconds
	leaderId            int  // leaderId of the current term
	leaderSelected      bool // whether a leader has been selected for the current term
	numVotes            int  // number of votes received in the current term
	appendEntryRecieved bool // whether an append entry has been recieved in the current term
	stopListening       bool // whether an election has been initiated
	lastLogIndex        int  // index of the last log entry
	commitIndex         int  // index of highest log entry known to be committed
	logEntries          []LogEntry
	majority            int
	applyCh             chan ApplyMsg
	lastApplied         int
	termFlag            bool
	followerFlag        bool
	// nextIndex           []int

	// Your data here.
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	// Your code here.

	// the leader returns the current term and true
	rf.mu.Lock()
	term = rf.term
	if rf.leaderId == rf.me {
		isleader = true
	} else {
		isleader = false
	}
	rf.mu.Unlock()
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here.
	// Example:
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.term)
	e.Encode(rf.logEntries)
	e.Encode(rf.votedFor)
	e.Encode(rf.lastApplied)
	data := w.Bytes()
	rf.persister.SaveRaftState(data)

}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	// Your code here.
	// Example:
	rf.mu.Lock()
	r := bytes.NewBuffer(data)
	d := gob.NewDecoder(r)
	d.Decode(&rf.term)
	d.Decode(&rf.logEntries)
	d.Decode(&rf.votedFor)
	d.Decode(&rf.lastApplied)
	rf.mu.Unlock()
}

// example RequestVote RPC arguments structure.
type RequestVoteArgs struct {
	// Your data here.
	RaftTerm    int
	CandidateId int
	LastLog     int
	LastLogTerm int
}

// example RequestVote RPC reply structure.
type RequestVoteReply struct {
	// Your data here.
	RaftTerm    int
	VoteGranted bool
}

type AppendEntryArgs struct {
	RaftTerm     int
	LeaderId     int
	Entries      []LogEntry
	LeaderCommit int
	PrevLogIndex int
}

type AppendEntryReply struct {
	RaftTerm int
	Success  bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here.
	rf.mu.Lock()
	// if the receiver's term is greater than or equal to the candidate's term, then the candidate's vote is denied.

	// We check whether the candidate's term is greater than the receiver's current term. If so, then the receiver updates its current term to the candidate's term and grants its vote to the candidate.
	if args.RaftTerm > rf.term || (args.RaftTerm == rf.term && rf.votedFor == -1) || (args.RaftTerm == rf.term && rf.votedFor == args.CandidateId) {
		rf.term = args.RaftTerm
		rf.persist()

		// we will check whether the candidate's log is at least as up-to-date as the receiver's log before granting a vote. The receiver denies its vote if its own log is more up-to-date than that of the candidate.
		// if the logs have last entries with different terms, then the log with the later term is more up-to-date. If the logs end with the same term, then whichever log is longer is more up-to-date.
		if len(rf.logEntries) > 0 && (rf.logEntries[len(rf.logEntries)-1].Term > args.LastLogTerm || (rf.logEntries[len(rf.logEntries)-1].Term == args.LastLogTerm && len(rf.logEntries) > args.LastLog)) {
			reply.VoteGranted = false
			reply.RaftTerm = rf.term
		} else {
			reply.VoteGranted = true
			rf.votedFor = args.CandidateId
			rf.persist()
			rf.stopListening = true
		}
		rf.mu.Unlock()
		return
	}
	if args.RaftTerm <= rf.term {
		reply.VoteGranted = false
		reply.RaftTerm = rf.term
		rf.mu.Unlock()
		return
	}
}
func (rf *Raft) AppendEntry(args AppendEntryArgs, reply *AppendEntryReply) {
	rf.mu.Lock()
	// if the receiver's term is greater than the leader's term, then the leader's append entry is denied.
	if args.RaftTerm < rf.term {
		rf.appendEntryRecieved = false
		rf.votedFor = -1
		rf.persist()
		reply.Success = false
		reply.RaftTerm = rf.term
		rf.leaderSelected = false
		rf.stopListening = false

	} else if args.RaftTerm >= rf.term {
		{
			// We check whether the leader's term is greater than the receiver's current term. If so, then the receiver updates its current term, logs, commit index, and leader id.
			rf.term = args.RaftTerm
			rf.logEntries = args.Entries
			rf.votedFor = -1
			rf.persist()
			rf.lastLogIndex = args.PrevLogIndex
			if args.LeaderCommit > rf.commitIndex {
				rf.followerFlag = true
				rf.commitIndex = args.LeaderCommit
			}
			rf.stopListening = false
			rf.leaderId = args.LeaderId
			rf.appendEntryRecieved = true
			rf.leaderSelected = true
			reply.Success = true
		}
	}
	rf.mu.Unlock()
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// returns true if labrpc says the RPC was delivered.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}
func (rf *Raft) sendAppendEntry(server int, args AppendEntryArgs, reply *AppendEntryReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntry", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := false
	rf.mu.Lock()
	if rf.leaderId == rf.me {
		//only the leader can append entries to the log
		rf.logEntries = append(rf.logEntries, LogEntry{Term: rf.term, Command: command})
		rf.persist()
		rf.termFlag = true
		isLeader = true
		term = rf.term
		index = len(rf.logEntries)
	}
	rf.mu.Unlock()
	return index, term, isLeader
}

// the tester calls Kill() when a Raft instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (rf *Raft) Kill() {
	// Your code here, if desired.

}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.term = 0
	rf.votedFor = -1
	rf.leaderId = -1
	rf.numVotes = 0
	rf.stopListening = false
	rf.leaderSelected = false
	rf.appendEntryRecieved = false
	rf.lastLogIndex = 0
	rf.commitIndex = -1
	rf.logEntries = []LogEntry{}
	rf.majority = 0
	rf.applyCh = applyCh
	rf.termFlag = false
	rf.lastApplied = 0
	electionTimeout := randomTimeout(400, 600)
	rf.electionTimeout = electionTimeout
	go rf.heartBeatListener()
	// Your initialization code here.
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	return rf
}

func randomTimeout(min int, max int) int {
	rand.Seed(time.Now().UnixNano())
	return rand.Intn(max-min+1) + min
}

func (rf *Raft) heartBeatListener() {
	timeout := randomTimeout(400, 600)

	for {
		rf.mu.Lock()
		timeout -= 5
		if !rf.stopListening {
			if rf.appendEntryRecieved {
				rf.appendEntryRecieved = false
				rf.stopListening = false
				//if the leader has committed any new entries, then the follower applies those entries to its state machine.
				if len(rf.logEntries) > 0 && rf.commitIndex != -1 && rf.followerFlag {
					for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
						if i > len(rf.logEntries) {
							break
						}
						command := rf.logEntries[i-1].Command
						rf.mu.Unlock()
						rf.applyCh <- ApplyMsg{Index: i, Command: command, UseSnapshot: false, Snapshot: nil}
						rf.mu.Lock()
						rf.lastApplied = i
					}
					rf.persist()
					rf.followerFlag = false
				}
				timeout = randomTimeout(400, 600)
			} else if timeout <= 0 {
				// if a follower does not receive append entries from the leader or discover a new leader before its election timeout elapses, then it begins an election to choose a new leader.
				rf.leaderSelected = false
				rf.appendEntryRecieved = false
				rf.stopListening = true
				go rf.electionInitiate()
			}
		}
		rf.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
}
func (rf *Raft) electionInitiate() {
	for {
		rf.mu.Lock()
		if rf.leaderSelected {
			rf.mu.Unlock()
			return
		} else {
			//we send out request vote RPCs to all other servers in the cluster.
			rf.stopListening = true
			rf.term++
			rf.votedFor = rf.me
			rf.persist()
			rf.numVotes = 1
			rf.leaderSelected = false
			rf.appendEntryRecieved = false
			peers := rf.peers
			me := rf.me
			termTemp := -1
			if len(rf.logEntries) > 0 {
				termTemp = rf.logEntries[len(rf.logEntries)-1].Term
			}
			args := RequestVoteArgs{RaftTerm: rf.term, CandidateId: rf.me, LastLog: len(rf.logEntries), LastLogTerm: termTemp}
			rf.mu.Unlock()
			go rf.requestingVotes(me, peers, args)
			timeout := randomTimeout(400, 600)

			// We now check whether the election has been won. If so, then the candidate becomes the leader and sends heartbeats to the other servers otherwise the candidate waits for a random amount of time and starts a new election.
			// If another server has won the election, then the candidate becomes a follower.
			for {
				time.Sleep(time.Duration(5) * time.Millisecond)
				timeout -= 5
				rf.mu.Lock()

				if rf.numVotes >= (len(rf.peers)+1)/2 {
					rf.leaderId = rf.me
					rf.leaderSelected = true
					rf.appendEntryRecieved = true
					rf.numVotes = 0
					rf.votedFor = -1
					rf.persist()
					rf.stopListening = true
					rf.mu.Unlock()
					go rf.appendEntrySender()
					return
				} else if !rf.leaderSelected || rf.appendEntryRecieved {
					rf.numVotes = 0
					rf.votedFor = -1
					rf.persist()
					rf.leaderSelected = true
					rf.stopListening = false
					rf.appendEntryRecieved = true
					rf.mu.Unlock()
					return
				} else if (timeout <= 0 && rf.numVotes == 0) || (timeout <= 0) {
					rf.leaderSelected = false
					rf.stopListening = true
					rf.mu.Unlock()
					break
				} else {
					rf.mu.Unlock()
				}

			}

		}

	}
}
func (rf *Raft) requestingVotes(me int, peers []*labrpc.ClientEnd, args RequestVoteArgs) {
	//applyEntries goroutine for requesting votes
	for i := range peers {
		if i != me {
			go rf.sendReqVoteHelper(i, args)
		}
	}
}
func (rf *Raft) sendReqVoteHelper(i int, args RequestVoteArgs) {
	//applyEntries function for sending request vote
	reply := RequestVoteReply{VoteGranted: false, RaftTerm: 0}
	ok := rf.sendRequestVote(i, args, &reply)
	if ok {
		rf.mu.Lock()
		if reply.VoteGranted {
			//if vote is granted, then increment the number of votes received.
			rf.numVotes++
			rf.mu.Unlock()
		} else if !reply.VoteGranted {
			//if vote is not granted, then check whether the receiver's term is less than the candidate's term. If so, then the receiver updates its current term to the candidate's term and becomes a follower.
			if reply.RaftTerm >= args.RaftTerm {
				rf.term = reply.RaftTerm
				rf.votedFor = -1
				rf.persist()
				rf.leaderSelected = false
				rf.appendEntryRecieved = false
				rf.numVotes = 0
				rf.stopListening = false
				rf.mu.Unlock()
				return
			}
		}
	}
}
func (rf *Raft) appendEntrySenderHelper(i int, args AppendEntryArgs) {
	//applyEntries function for sending append entry
	reply := AppendEntryReply{Success: false}
	ok := rf.sendAppendEntry(i, args, &reply)
	if ok {
		rf.mu.Lock()
		if !reply.Success {
			//if the receiver's term is greater than the leader's term, then the leader's append entry is denied and the leader becomes a follower.
			if reply.RaftTerm > args.RaftTerm {
				rf.term = reply.RaftTerm
				rf.votedFor = -1
				rf.persist()
				rf.leaderSelected = false
				rf.appendEntryRecieved = false
				rf.stopListening = false
				rf.leaderId = -1

				rf.termFlag = false

			}
		} else if reply.Success && len(args.Entries) == rf.lastLogIndex {
			//update the majority with the number of successful append entries
			rf.majority++
		}
		rf.mu.Unlock()
	}
}
func (rf *Raft) appendEntrySender() {
	timeout := 0
	for {
		rf.mu.Lock()
		timeout -= 5
		if rf.leaderSelected && rf.leaderId == rf.me && timeout <= 0 {
			rf.majority = 1
			go rf.applyEntries()
			timeout = 150
		}
		if len(rf.logEntries) > 0 && rf.leaderSelected && rf.leaderId == rf.me && ((len(rf.peers)%2 == 0 && rf.majority > ((len(rf.peers)+1)/2)) || (len(rf.peers)%2 != 0 && rf.majority >= ((len(rf.peers)+1)/2))) {
			//If a majority of followers have responded with success, then the leader commits the entry.
			rf.majority = 1
			if rf.termFlag {
				rf.commitIndex = rf.lastLogIndex
				for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
					if i > len(rf.logEntries) {
						break
					}
					command:=rf.logEntries[i-1].Command
					rf.mu.Unlock()

					rf.applyCh <- ApplyMsg{Index: i, Command: command, UseSnapshot: false, Snapshot: nil}
					rf.mu.Lock()
					rf.lastApplied = i
				}
				rf.persist()
				go rf.applyEntries()
				timeout = 150
			}
		} else if !rf.leaderSelected && timeout != 0 {
			rf.stopListening = false
			rf.mu.Unlock()
			return
		}
		rf.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
}

func (rf *Raft) applyEntries() {
	rf.mu.Lock()
	rf.lastLogIndex = len(rf.logEntries)
	args := AppendEntryArgs{RaftTerm: rf.term, LeaderId: rf.me, Entries: rf.logEntries, LeaderCommit: rf.lastApplied, PrevLogIndex: rf.lastLogIndex}
	for i := range rf.peers {
		if i != rf.me && rf.stopListening {
			go rf.appendEntrySenderHelper(i, args)
		}
	}
	rf.mu.Unlock()
}
