/*
- we will have a kvstruct representing each server, it will have a map of key value pairs
- Client sends RPC to each server, if a server is not the leader, it will return a WrongLeader error
- if a server is the leader, it will append the command to its log and replicate it to other servers
- implement infinit loop in client and add if conditions/send different errors
*/

package raftkv

import (
	"encoding/gob"
	"RAFT/labrpc"
	"log"
	"RAFT/raft"
	"sync"
	"time"
)

const Debug = 1

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug > 0 {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Type      string
	Key       string
	Value     string
	ClientId  int64
	RequestId int64
}

type RaftKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	maxraftstate int // snapshot if log grows this big

	isApplied   chan int
	kvStore      map[string]string
	listRequests map[int64][]int64
	// Your definitions here.
}

func (kv *RaftKV) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	kv.mu.Lock()
	_, isl := kv.rf.GetState()
	if !isl {
		reply.Err = "WrongLeader"
		reply.WrongLeader = true
		kv.mu.Unlock()
		return
	}
	op := Op{
		Type:      "Get",
		Key:       args.Key,
		Value:     "",
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
	}

	requests, ok := kv.listRequests[args.ClientId]
	if ok {
		for _, request := range requests {
			if request == args.RequestId {
				reply.WrongLeader = false
				value, ok := kv.kvStore[args.Key]
				if ok {
					reply.Err = "OK"
					reply.Value = value
				} else {
					reply.Err = "key not found"
					reply.Value = ""
				}
				kv.mu.Unlock()
				return
			}
		}
	}
	_, _, _ = kv.rf.Start(op)
	leader := <-kv.isApplied
	if leader == 1 {
		reply.WrongLeader = false
		value, ok := kv.kvStore[args.Key]
		if ok {
			reply.Err = "OK"
			reply.Value = value
		} else {
			reply.Err = "key not found"
			reply.Value = ""
		}

	} else if leader == 0 {
		reply.WrongLeader = false
		reply.Err = "timeout"
		reply.Value = ""
	}
	kv.mu.Unlock()
}
func (kv *RaftKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	kv.mu.Lock()
	_, isl := kv.rf.GetState()
	if !isl {
		reply.Err = "WrongLeader"
		reply.WrongLeader = true
		kv.mu.Unlock()
		return
	}
	op := Op{
		Type:      args.Op,
		Key:       args.Key,
		Value:     args.Value,
		ClientId:  args.ClientId,
		RequestId: args.RequestId,
	}
	requests, ok := kv.listRequests[args.ClientId]
	if ok {
		for _, request := range requests {
			if request == args.RequestId {
				reply.WrongLeader = false
				reply.Err = "OK"
				kv.mu.Unlock()
				return
			}
		}
	}
	_, _, _ = kv.rf.Start(op)
	applied := <-kv.isApplied
	if applied == 1 {
		reply.WrongLeader = false
		reply.Err = "OK"

	}
	if applied == 0 {
		reply.WrongLeader = false
		reply.Err = "timeout"
	}
	kv.mu.Unlock()
}

// the tester calls Kill() when a RaftKV instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (kv *RaftKV) Kill() {
	kv.rf.Kill()
	// Your code here, if desired.
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots with persister.SaveSnapshot(),
// and Raft should save its state (including log) with persister.SaveRaftState().
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *RaftKV {
	// call gob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	gob.Register(Op{})

	kv := new(RaftKV)
	kv.me = me
	kv.maxraftstate = maxraftstate

	// Your initialization code here.
	kv.isApplied = make(chan int, 10)
	go kv.readApplyCh()
	kv.kvStore = make(map[string]string)
	kv.listRequests = make(map[int64][]int64)
	kv.applyCh = make(chan raft.ApplyMsg, 100)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	return kv
}
func (kv *RaftKV) readApplyCh() {
	timeout := 1000
	for {
		time.Sleep(10 * time.Millisecond)
		timeout = timeout - 10
		select {
		case msg := <-kv.applyCh:
			{
				command := msg.Command.(Op)
				key := command.Key
				value := command.Value
				if command.Type == "Put" {
					kv.kvStore[key] = value
					lists, ok := kv.listRequests[command.ClientId]
					if !ok {
						kv.listRequests[command.ClientId] = make([]int64, command.RequestId)
					}
					kv.listRequests[command.ClientId] = append(lists, command.RequestId)
					_, isleader := kv.rf.GetState()

					if isleader {

						kv.isApplied <- 1
					}
				} else if command.Type == "Append" {
					oldValue, ok := kv.kvStore[key]
					if !ok {
						oldValue = ""
					}
					oldValue += value
					kv.kvStore[key] = oldValue
					lists, ok := kv.listRequests[command.ClientId]
					if !ok {
						kv.listRequests[command.ClientId] = make([]int64, command.RequestId)

					}
					kv.listRequests[command.ClientId] = append(lists, command.RequestId)
					_, isleader := kv.rf.GetState()
					if isleader {
						kv.isApplied <- 1
					}
				} else if command.Type == "Get" {
					lists, ok := kv.listRequests[command.ClientId]
					if !ok {
						kv.listRequests[command.ClientId] = make([]int64, command.RequestId)

					}
					kv.listRequests[command.ClientId] = append(lists, command.RequestId)

					_, isleader := kv.rf.GetState()
					if isleader {
						kv.isApplied <- 1
					}
				}
				timeout = 1000
			}
		default:
			{
				if timeout <= 0 {

					_, isleader := kv.rf.GetState()
					if isleader {
						kv.isApplied <- 0
					}
					timeout = 1000
				}
			}

		}
	}
}
