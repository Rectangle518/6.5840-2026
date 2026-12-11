
## Lab 3: Raft

### 3A: Leader 选举

3A 部分主要实现的是 Leader 选举，主要就是实现两个 RPC 调用，一个是选举时的投票，另一个是心跳机制。下面解释一下具体的实现思路和逻辑。

目前的 `Raft` 类是这样的。

```go
type raftRole uint8

const (
	follower raftRole = iota
	candidate
	leader
)

type Raft struct {
	mu        sync.Mutex 
	peers     []*labrpc.ClientEnd 
	persister *tester.Persister
	me        int                 

	term		 int
	role 	  	 raftRole
	votedfor 	 int
	electionDeadline  time.Time
	lastHeartbeatSent time.Time

	lastLogIndex int
	lastLogTerm  int
	commitIndex  int
	lastApplied  int
}
```

主要解释一下：

- `votedfor` 表示在当前 term 下，已经投给了哪个节点。
- `electionDeadline` 表示选举超时时间，也是这个节点最早可以发起下一轮选举的时间点。
- `lastHeartbeatSent` 表示如果当前节点是 leader，最后一次发送心跳的时间。

> [!tip]
> 
> `lastHeartbeatSent` 让 Leader 知道下一轮心跳该发了吗？
> `electionDeadline` 让 Follower 或 Candidate 知道下一轮选举该开始了吗？

先解释选举 leader 的逻辑。

每个节点会记录一个属于自己的 `electionDeadline`，当 `electionDeadline` 到了，节点就会发起选举。发起选举的节点会将自己的 term 加一，表示进入新的任期，然后把自己的身份变为 candidate，然后向其他节点发送 `RequestVote` RPC 请求，请求其他节点投票给自己。

这里有一个细节处理，每次设置或者重置 `electionDeadline` 的时候，都会加入一些随机的延迟，可以在很大程度上避免多个节点同时发起选举。

其他节点在收到 `RequestVote` 请求的时候，需要判断三件事情，然后再决定此次是否投票。第一，如果请求的 term 小于自己的 term，说明候选者的 term 已经过时了，直接拒绝，并把自己的 term 放在响应中返回（之后 candidate 收到响应时，发现了响应中有更加新的 term，所以 candidate 会更新自己的 term，并重新切换回 follower 身份）。第二，如果自己在当前 term 已经投过票给其他 candidate，那么拒绝投票。第三，根据请求的 `lastLogIndex` 和 `lastLogTerm` 判断候选者的日志是否足够新，如果比自己的旧，那么拒绝投票。如果通过了以上三个检查，那么就投票给这个节点，并更新自己的 `votedfor`。

当 candidate 收到超过半数的投票时，就会成为 leader，并开始发送心跳。

这里也有一个点需要注意，每个节点都有一把锁，用于保护自己的状态。当节点等待 RPC 响应的时候，不能一直持有这个锁，否则可能导致这个节点在等待网络响应期间无法处理其他 RPC 请求，也可能产生严重的阻塞问题。

接下来解释心跳机制。

这里的心跳机制是直接使用 `AppendEntries` RPC 来实现的，当暂时没有新的日志需要复制时，leader 可以发送不包含新日志条目的 `AppendEntries` 请求，作为心跳。

Leader 会每隔一段时间检查一下，如果距离上次发送心跳的时间超过了指定的心跳间隔，那么就并发地向每个节点发送心跳，并更新自己的 `lastHeartbeatSent`。其他节点在收到 Leader 的心跳时，先检查一下 leader 的任期，如果发现 leader 的任期旧了，则会拒绝这个心跳并回复自己的更加新的任期（leader 如果收到更高任期的回复，也会更新任期、退回 follower 并清空旧票）。如果 leader 的任期更加新，那么更新自己的 term，清空自己的 `votedfor`。最后，重置自己的 `electionDeadline`，确保自己的身份是 follower，返回成功响应。

下面是测试命令，在 `src/` 目录下执行。

```bash
# 单次测试
make RUN="-run 3A" raft1

# 多轮测试（例如运行 50 轮）
RUN="-run 3A" ./run-lab3-tests.sh 50
```

### 3B: 日志复制

3B 部分主要实现的是日志复制。

首先给 Raft 节点加上了一些新的字段。

```go
type LogEntry struct {
	Term    int
	Command interface{}
}

type Raft struct {
	// ... 之前 3A 部分已有的字段省略
	nextIndex    []int
	matchIndex   []int
	log		     []LogEntry
}

```

- `nextIndex[peer]` 表示 Leader 下一次打算从哪个索引开始发给这个 follower。
- `matchIndex[peer]` 表示 Leader 已确认这个 follower 与自己匹配到的最高索引。

然后我们需要实现 `Start()` 方法，这个方法是提供给上层应用的，比如提供给上层的 KV 服务。当上层调用这个方法时，我们在这个方法里判断当前节点是否认为自己是 Leader，若不是则直接返回，若是，则把上层传入的命令连同当前 term 打包成一个 `LogEntry` 放入自己的日志列表，随后返回 `(index, term, true)`。注意这个方法是并发调用的，所以需要加锁，确保每次调用能产生唯一递增的 index。

> [!important]
> 
> 区分一条日志的三个状态：**追加**是命令写入 leader 的本地日志，**提交**是 Raft 确认这条日志可以交付，**应用**是节点把它交给上层执行。
> 
> Start() 返回成功时，完成的是第一步。

接下来实现 Leader 发送日志与 follower 接收日志的逻辑。

Follower 接收的时候，先检查任期，再检查 `args.PrevLogIndex` 对应的本地条目是否存在，任期是否匹配。匹配后逐条进行合并，相同索引、相同任期的条目跳过，遇到第一处冲突，就从那里截断本地日志并追加 Leader 发送过来的新条目。

关于 Leader 的，我们需要先考虑，一个节点当选 leader 后，如何初始化自己的 `nextIndex` 和 `matchIndex`。每次当选，leader 会重新初始化复制进度。每个 follower 的 `nextIndex` 从 leader 日志末尾的下一格开始，`matchIndex` 从 0 开始。注意，我们在每个节点的日志索引为 0 的地方放一个空的 `LogEntry`，这样可以方便处理第一条真实日志的 `PrevLogIndex` 和 `PrevLogTerm`。

> [!tip]
> 
> 还有一种可能，把 `nextIndex` 和 `matchIndex` 合并为一个，始终让 nextIndex = matchIndex + 1，初始化 `matchIndex` 都为 0，每次新的 Leader 当选后，都会从第一条日志开始发。这样写，在正确性上是可行的，实现起来也简单，但是牺牲了日志复制的效率，每次新 Leader 都从第一条日志开始发，产生大量不必要的日志传输。
> 
> 这个方案本质上是放弃了乐观试探，改为从已确认的匹配位置开始复制。

Leader 发送的时候，用 `nextIndex - 1` 填 `PrevLogIndex`，带上该条目的 `PrevLogTerm`，再带上从 `nextIndex` 开始的日志。日志已追上的 follower 会收到空的心跳。注意，构造请求时在锁内复制 Entries，释放锁后再发 RPC。

Leader 处理回复，成功时用 `PrevLogIndex + len(Entries)` 更新 `matchIndex`，并推进 `nextIndex`。需要注意，由于网络传输的问题，先发出的请求可能后到，Leader 也可能向一个 follower 发送了多次请求，所以需要防止一些旧请求的干扰。这里的处理方式是，如果收到的回复是成功，那么用 `max` 更新这个两个数组，确保不会回退；如果收到的是失败，只有在回复仍对应当前发送起点的情况下，即 `rf.nextIndex[peer] == args.PrevLogIndex + 1`，将 `nextIndex` 回退一格。

> [!note]
> 
> 这里尚未实现快速日志回退。

接下来是 Leader 推进提交。`advanceCommitLocked()` 会找出满足条件的最大索引 N。N 必须超过当前 `commitIndex`，条目必须属于 leader 的当前任期，并且超过半数的节点的复制进度已经到了 N。Leader 自己计一票，其他节点通过 matchIndex 计数。满足以上条件，就可以提交，提交 N 时，它之前的日志也随前缀一起提交。注意，单节点集群在 `Start()` 追加后直接检查提交条件。

Leader 在后续的 `AppendEntries` 中用 `LeaderCommit` 通知 follower，这个上限可以防止 follower 把尚未对齐的旧后缀日志交付出去。

最后是每个节点按索引把已提交的命令交给上层。`Make()` 给每个节点启动一个 `applier()`。当 `lastApplied < commitIndex`，它就在锁内取出 lastApplied + 1 对应的命令，解锁后通过 applyCh 发送 ApplyMsg，等到发送完成之后，再加锁更新 lastApplied 即可。

还要注意一点，选举也要考虑日志，这一点在 3A 中已经实现。

下面是测试命令。

```bash
# 单次测试
make RUN="-run 3B" raft1

# 多轮测试（例如运行 50 轮）
RUN="-run 3B" ./run-lab3-tests.sh 50
```

总结一下目前用到的函数。

| 类别 | 函数 |
|---|---|
| 上层调用的入口 | `Make()`、`GetState()`、`Start()` |
| 常驻 goroutine | `ticker()`、`applier()` |
| RPC handler | `RequestVote()`、`AppendEntries()` |
| 发起一轮 RPC 的方法 | `requestVotes()`、`broadcastAppendEntries()` |
| 短期 RPC goroutine | 上述两个方法里的 `go func(peer int) { ... }` |
| RPC 调用封装 | `sendRequestVote()`、`sendAppendEntries()` |
| 内部方法（调用者需持锁） | `resetElectionDeadlineLocked()`、`beginElectionLocked()`、`becomeLeaderLocked()`、`advanceCommitLocked()` |

一个调用层次示例。

```
leader 的 ticker()                        常驻 goroutine
  └─ broadcastAppendEntries()             直接调用，遍历 followers
       └─ go func(peer int)               为每个 follower 启动一个短期 go 协程
            └─ sendAppendEntries()        发送 RPC 并等待回复
                ──网络──▶ follower 的 AppendEntries()  RPC handler
```