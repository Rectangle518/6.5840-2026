package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type raftRole uint8

const (
	follower raftRole = iota
	candidate
	leader
)

const (
	noVote            = -1
	heartbeatInterval = 120 * time.Millisecond
)

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	term		 int
	role 	  	 raftRole
	votedfor 	 int
	electionDeadline  time.Time
	lastHeartbeatSent time.Time

	nextIndex    []int
	matchIndex   []int

	log		     []LogEntry
	lastLogIndex int
	lastLogTerm  int
	commitIndex  int
	lastApplied  int
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.term
	isleader = rf.role == leader
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
    Term         int
	LeaderId     int
    PrevLogIndex int
    PrevLogTerm  int
    Entries      []LogEntry
    LeaderCommit int
}

type AppendEntriesReply struct {
    Term          int
    Success       bool

	// 用于快速日志回退
	XTerm   int   // Follower 冲突位置上的日志任期
    XIndex  int   // Follower 中该冲突任期第一次出现的位置
    XLen    int   // Follower 日志末尾之后的下一个索引
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 先更新任期，再判断给不给票
	if args.Term > rf.term {
		rf.term = args.Term
		rf.role = follower
		rf.votedfor = noVote
	}

	reply.Term = rf.term
	reply.VoteGranted = false

	if args.Term < rf.term {
		return
	}

	if rf.votedfor != noVote && rf.votedfor != args.CandidateId {
		return
	}

	if args.LastLogTerm < rf.lastLogTerm || (args.LastLogTerm == rf.lastLogTerm && args.LastLogIndex < rf.lastLogIndex) {
		return
	}

	rf.resetElectionDeadlineLocked()
	rf.votedfor = args.CandidateId
	reply.VoteGranted = true
}

// RPC 的 AppendEntries 处理函数
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()	
	
	// 3A. 如果 leader 的任期小于当前节点的任期，拒绝请求并携带自己的任期号返回
	if args.Term < rf.term {
		reply.Term = rf.term
		reply.Success = false
		return
	}

	// 3A. 如果 leader 的任期大于当前节点的任期，清空投票记录
	if args.Term > rf.term {
	    rf.votedfor = noVote
	}

	// 3A. 重置选举超时时间，确保自己的角色是 follower，确保任期号等于 leader 的任期号
	rf.resetElectionDeadlineLocked()
	rf.role = follower
	rf.term = args.Term

	// 3B. 检验前一条日志是否匹配
	prev := args.PrevLogIndex
	if prev < 0 || prev >= len(rf.log) || rf.log[prev].Term != args.PrevLogTerm {
		reply.Term = rf.term
		reply.Success = false
		return
	}

	// 3B. 前一条日志匹配，开始合并日志
	// 合并 Entries，从 PrevLogIndex + 1 开始，覆盖本地日志
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index <= rf.lastLogIndex {
			if rf.log[index].Term != entry.Term {
				rf.log = rf.log[:index]
				rf.lastLogIndex = index - 1
				rf.lastLogTerm = rf.log[rf.lastLogIndex].Term
			} else {
				continue
			}
		}
		rf.log = append(rf.log, entry)
		rf.lastLogIndex++
		rf.lastLogTerm = entry.Term
	}

	confirmed := args.PrevLogIndex + len(args.Entries)
	commitCandidate := min(args.LeaderCommit, confirmed)
	rf.commitIndex = max(rf.commitIndex, commitCandidate)

	reply.Term = rf.term
	reply.Success = true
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
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
    ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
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
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != leader {
		isLeader = false
		term = rf.term
		return index, term, isLeader
	}

	rf.log = append(rf.log, LogEntry{Term: rf.term, Command: command})
	rf.lastLogIndex++
	rf.lastLogTerm = rf.term
	index = rf.lastLogIndex
	term = rf.term

	if len(rf.peers) == 1 {
		rf.advanceCommitLocked()
	}

	return index, term, isLeader
}


// 这个函数：设置随机截止时间
// electionDeadline 让 Follower 知道下一轮选举该开始了吗
func (rf *Raft) resetElectionDeadlineLocked() {
    timeout := time.Duration(450 + rand.Intn(400)) * time.Millisecond
    rf.electionDeadline = time.Now().Add(timeout)
}


// 这个函数：当节点成为 Leader 时，初始化 nextIndex 和 matchIndex
func (rf *Raft) becomeLeaderLocked() {
	rf.role = leader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastLogIndex + 1
		rf.matchIndex[i] = 0
	}
}

// 这个函数：当节点是 Leader 时，尝试推进 commitIndex
func (rf *Raft) advanceCommitLocked() {
	for N := rf.commitIndex + 1; N <= rf.lastLogIndex; N++ {
		if rf.log[N].Term != rf.term {
			continue
		}
		count := 1 // 包括自己在内
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			if rf.matchIndex[i] >= N {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = N
		}
	}
}


func (rf *Raft) applier(applyCh chan raftapi.ApplyMsg) {
	for true {
		rf.mu.Lock()
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		index := rf.lastApplied + 1
		command := rf.log[index].Command
		rf.mu.Unlock()

		applyCh <- raftapi.ApplyMsg{
		    CommandValid: true,
		    Command:      command,
		    CommandIndex: index,
		}

		rf.mu.Lock()
		rf.lastApplied = index
		rf.mu.Unlock()
	}
}


func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		if rf.role != leader && !time.Now().Before(rf.electionDeadline) {
			rf.term++
			rf.role = candidate
			rf.votedfor = rf.me
			rf.resetElectionDeadlineLocked()

			args := RequestVoteArgs{
				Term:         rf.term,
				CandidateId:  rf.me,
				LastLogIndex: rf.lastLogIndex,
				LastLogTerm:  rf.lastLogTerm,
			}
			votes := 1 // 已经给自己投了一票
			majority := len(rf.peers)/2 + 1
			if votes == majority {
				// rf.role = leader // 单节点集群
				rf.becomeLeaderLocked()
			}

			rf.mu.Unlock()

			// 给其他每个节点发送拉票的 RPC 请求，使用 goroutine 并发发送
			for i := range rf.peers {
				if i == rf.me {
					continue
				}
				go func(peer int) {
					reply := RequestVoteReply{}
					if !rf.sendRequestVote(peer, &args, &reply) {
						return
					}

					rf.mu.Lock()
					defer rf.mu.Unlock()

					if reply.Term > rf.term {
					    rf.term = reply.Term
					    rf.role = follower
					    rf.votedfor = noVote
						return
					}

					if rf.role != candidate || rf.term != args.Term || !reply.VoteGranted {
						return
					}

					votes++
					if votes == majority {
					    rf.becomeLeaderLocked()
					}
				}(i)
			}
		} else if rf.role == leader && time.Since(rf.lastHeartbeatSent) >= heartbeatInterval {
		    // args := AppendEntriesArgs{
			// 	Term: rf.term,
			// }
			rf.lastHeartbeatSent = time.Now()
			sendingTerm := rf.term

			rf.mu.Unlock()

			for i := range rf.peers {
			    if i == rf.me {
			        continue
			    }

			    rf.mu.Lock()
				if rf.role != leader || rf.term != sendingTerm {
					rf.mu.Unlock()
					break
				}

				next := rf.nextIndex[i]
			    args := AppendEntriesArgs{
			        Term:         sendingTerm,
			        LeaderId:     rf.me,
			        PrevLogIndex: next - 1,
			        PrevLogTerm:  rf.log[next-1].Term,
			        Entries:      append([]LogEntry(nil), rf.log[next:]...),
			        LeaderCommit: rf.commitIndex,
			    }
			    rf.mu.Unlock()

			    go func(peer int) {
			        reply := AppendEntriesReply{}
			        if !rf.sendAppendEntries(peer, &args, &reply) {
			            return
			        }

			        rf.mu.Lock()
			        defer rf.mu.Unlock()

			        if reply.Term > rf.term {
			            rf.term = reply.Term
			            rf.role = follower
			            rf.votedfor = noVote
					}

			        if rf.role != leader || rf.term != args.Term {
			            return
			        }

			        if reply.Success {
			            confirmed := args.PrevLogIndex + len(args.Entries)
						rf.matchIndex[peer] = max(rf.matchIndex[peer], confirmed)
						rf.advanceCommitLocked()
						rf.nextIndex[peer] = max(rf.nextIndex[peer], rf.matchIndex[peer]+1)
			        } else if rf.nextIndex[peer] == args.PrevLogIndex + 1 {
						rf.nextIndex[peer] = max(rf.matchIndex[peer]+1, args.PrevLogIndex)
					}
				}(i)
			}
		} else {
		    rf.mu.Unlock()
		}
		

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		// ms := 50 + (rand.Int63() % 300)
		// time.Sleep(time.Duration(ms) * time.Millisecond)
		time.Sleep(10 * time.Millisecond)
	}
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
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	rf.term = 0
	rf.role = follower
	rf.votedfor = noVote

	rf.log = []LogEntry{{Term: 0, Command: nil}} // 初始化日志，索引从 1 开始
	rf.lastLogIndex = 0
	rf.lastLogTerm = 0
	rf.commitIndex = 0
	rf.lastApplied = 0

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	// 零值的截止时间会让节点刚启动就参与竞选，所以需要设置一个随机截止时间
	rf.resetElectionDeadlineLocked()
	go rf.ticker()
	go rf.applier(applyCh)

	return rf
}
