package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// 任务ID
// 任务状态（Idle、Running、Completed）
// 任务对应的文件名
// 任务开始时间
type MapTask struct {
	id           int
	status       string
	fileName     string
	startTime    time.Time
	attemptId    int
}

type ReduceTask struct {
	id           int
	status       string
	startTime    time.Time
	attemptId    int
}

type Coordinator struct {
	// Your definitions here.
	mapTasks                 []MapTask
	reduceTasks              []ReduceTask
	nMap                     int
	nReduce                  int
	countAssignedMapTask     int
	countCompletedMapTask    int
	countAssignedReduceTask  int
	countCompletedReduceTask int

	taskMutex           sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {

	c.taskMutex.Lock()
	defer c.taskMutex.Unlock()
	
	// 1. 检查是否有未分配的 map任务
	if c.countCompletedMapTask < c.nMap {
		// 分配一个 map 任务给 worker
		for i := range c.mapTasks {
			if c.mapTasks[i].status == "Idle" || (time.Since(c.mapTasks[i].startTime) > 10 * time.Second && c.mapTasks[i].status == "Running") {
				c.mapTasks[i].status = "Running"
				c.mapTasks[i].startTime = time.Now()
				c.countAssignedMapTask++
				reply.MapTaskId = c.mapTasks[i].id
				reply.NMap = c.nMap
				reply.NReduce = c.nReduce
				reply.Filename = c.mapTasks[i].fileName
				reply.TaskType = "Map"
				reply.AttemptId = c.mapTasks[i].attemptId
				c.mapTasks[i].attemptId++
				return nil
			}
		}
	}

	if c.countCompletedMapTask < c.nMap {
		reply.TaskType = ""
		reply.MapTaskId = -1
		reply.ReduceTaskId = -1
		reply.NMap = c.nMap
		reply.NReduce = c.nReduce
		reply.Filename = ""
		return nil
	}

	// 2. 检查是否有未分配的 reduce 任务
	if c.countCompletedReduceTask < c.nReduce {
		// 分配一个 reduce 任务给 worker
		for i := range c.reduceTasks {
			if c.reduceTasks[i].status == "Idle" || (time.Since(c.reduceTasks[i].startTime) > 10 * time.Second && c.reduceTasks[i].status == "Running") {
				c.reduceTasks[i].status = "Running"
				c.reduceTasks[i].startTime = time.Now()
				c.countAssignedReduceTask++
				reply.ReduceTaskId = c.reduceTasks[i].id
				reply.NMap = c.nMap
				reply.NReduce = c.nReduce
				reply.Filename = "Reduce task without file"
				reply.TaskType = "Reduce"
				reply.AttemptId = c.reduceTasks[i].attemptId
				c.reduceTasks[i].attemptId++
				return nil
			}
		}
	}

	reply.TaskType = ""
	reply.MapTaskId = -1
	reply.ReduceTaskId = -1
	reply.NMap = c.nMap
	reply.NReduce = c.nReduce
	reply.Filename = ""
	return nil
}


func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
    
	c.taskMutex.Lock()
	defer c.taskMutex.Unlock()

	if args.TaskType == "Map" {
	    if c.mapTasks[args.MapTaskId].status == "Running" {
	        if args.Status == "Completed" {
	            c.mapTasks[args.MapTaskId].status = "Completed"
	            c.countCompletedMapTask++
				reply.Success = true
				return nil
	        }
	    } else {
	        reply.Success = false
		}
	}

	if args.TaskType == "Reduce" {
	    if c.reduceTasks[args.ReduceTaskId].status == "Running" {
	        if args.Status == "Completed" {
	            c.reduceTasks[args.ReduceTaskId].status = "Completed"
	            c.countCompletedReduceTask++
				reply.Success = true
				return nil
	        }
	    } else {
	        reply.Success = false
		}
	}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {

	// 将当前的 Coordinator 实例 c 注册到Go的 net/rpc 包中。
	// 这样该结构体中满足RPC规则的方法（首字母大写、有两个参数且第二个参数为指针等）就可以被远程调用。
	rpc.Register(c)

	// 将RPC服务绑定到HTTP协议上。
	// 这意味着RPC的调用和响应将通过HTTP协议进行传输，而不是直接使用底层的TCP/Unix流。
	rpc.HandleHTTP()

	// 尝试删除指定路径的套接字文件。
	// 因为Unix域套接字是依靠文件系统来寻址的，如果程序上次异常退出，该文件可能会残留，导致新的监听失败。
	os.Remove(sockname)

	// 在指定的文件路径 sockname 上创建一个Unix域套接字监听器。
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}

	// 启动一个新的Goroutine，使用Go内置的HTTP服务器在刚才创建的监听器 l 上提供HTTP服务。
	// 传入 nil 表示使用默认的HTTP多路复用器（DefaultServeMux），这正是 rpc.HandleHTTP() 注册RPC处理函数的地方。
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.

	c.taskMutex.Lock()
	defer c.taskMutex.Unlock()

	// 1. 检查所有 Reduce 任务是否已完成
	if c.countCompletedReduceTask >= c.nReduce {
		ret = true
	}

	// 2. 如果所有任务都已完成，则返回 true，否则返回 false

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.

	// 1. 初始化 Coordinator 实例
	c.mapTasks = make([]MapTask, len(files))
	for i, file := range files {
		c.mapTasks[i] = MapTask{
			id:        i,
			status:    "Idle",
			fileName:  file,
			startTime: time.Time{},
			attemptId: 0,
		}
	}

	c.reduceTasks = make([]ReduceTask, nReduce)
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = ReduceTask{
			id:        i,
			status:    "Idle",
			startTime: time.Time{},
			attemptId: 0,
		}
	}

	c.nMap = len(files)
	c.nReduce = nReduce
	c.countAssignedMapTask = 0
	c.countCompletedMapTask = 0
	c.countAssignedReduceTask = 0
	c.countCompletedReduceTask = 0

	// 2. 启动 RPC 服务
	c.server(sockname)
	return &c
}
