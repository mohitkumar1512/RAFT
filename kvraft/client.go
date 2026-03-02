package raftkv

import (
	"crypto/rand"
	"RAFT/labrpc"
	"math/big"
)

type Clerk struct {
	servers []*labrpc.ClientEnd
	// You will have to modify this struct.
	clientId  int64
	requestId int64
	leaderId  int
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	// You'll have to add code here.
	ck.clientId = nrand()
	ck.requestId = 0
	ck.leaderId = -1
	return ck
}

// fetch the current value for a key.
// returns "" if the key does not exist.
// keeps trying forever in the face of all other errors.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("RaftKV.Get", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.
func (ck *Clerk) Get(key string) string {
	// You will have to modify this function.

	ARGS := GetArgs{
		Key:       key,
		ClientId:  ck.clientId,
		RequestId: ck.requestId,
	}
	REPLY := GetReply{
		WrongLeader: true,
		Err:         "garbage",
		Value:       "",
	}
	for {
		if ck.leaderId != -1 {
			ok := ck.servers[ck.leaderId].Call("RaftKV.Get", &ARGS, &REPLY)
			if ok && REPLY.Err == "OK" {
				ck.requestId++
				return REPLY.Value
			}
			if ok && REPLY.Err == "key not found" {
				ck.requestId++

				return ""
			} else if ok && REPLY.Err == "WrongLeader" {
				ck.leaderId = -1
			}
		} else {
			for server := 0; server < len(ck.servers); server++ {
				ok := ck.servers[server].Call("RaftKV.Get", &ARGS, &REPLY)
				if ok && REPLY.Err == "OK" {
					ck.leaderId = server
					ck.requestId++
					return REPLY.Value
				}
				if ok && REPLY.Err == "key not found" {
					ck.leaderId = server
					ck.requestId++

					return ""
				} else if ok && REPLY.Err == "WrongLeader" {
					ck.leaderId = -1
				} else if ok && REPLY.Err == "timeout" {
					ck.leaderId = server
					break
				}
			}
		}
	}
}

// shared by Put and Append.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("RaftKV.PutAppend", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.
func (ck *Clerk) PutAppend(key string, value string, op string) {
	// You will have to modify this function.

	ARGS := PutAppendArgs{
		Key:       key,
		Value:     value,
		Op:        op,
		ClientId:  ck.clientId,
		RequestId: ck.requestId,
	}

	REPLY := PutAppendReply{
		WrongLeader: true,
		Err:         "",
	}

	for {

		if ck.leaderId != -1 {
			
			ok := ck.servers[ck.leaderId].Call("RaftKV.PutAppend", &ARGS, &REPLY)
			if ok && REPLY.Err == "OK" {
				ck.requestId++
				return
			} else if ok && REPLY.Err == "WrongLeader" {
				ck.leaderId = -1
			}

		} else {

			for i := 0; i < len(ck.servers); i++ {
				ok := ck.servers[i].Call("RaftKV.PutAppend", &ARGS, &REPLY)
				if ok && REPLY.Err == "OK" {
					ck.leaderId = i
					ck.requestId++
					return
				} else if ok && REPLY.Err == "WrongLeader" {
					ck.leaderId = -1
				} else if ok && REPLY.Err == "timeout" {
					ck.leaderId = i
					break
				}
			}

		}
	}

}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}
