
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

