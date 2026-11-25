package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type RequestTaskArgs struct {
    
}

type RequestTaskReply struct {
    TaskType      string
	MapTaskId     int
	ReduceTaskId  int
	NMap          int
	NReduce       int
	Filename      string
	AttemptId     int
}

type ReportTaskArgs struct {
    TaskType      string
    MapTaskId     int
    ReduceTaskId  int
    Status        string
}

type ReportTaskReply struct {
    Success bool
}