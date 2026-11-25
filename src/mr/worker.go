package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.

	for {

		reply, err := CallRequestTask()
		if err != nil {
			log.Printf("CallRequestTask failed: %v", err)
			return
		}

		taskType := reply.TaskType
		if taskType == "" {
			time.Sleep(time.Second)
			continue
		}

		filename := reply.Filename
		nReduce := reply.NReduce
		nMap := reply.NMap
		attemptId := reply.AttemptId

		if taskType == "Map" {
			err = executeMapTask(reply.MapTaskId, attemptId, filename, nReduce, mapf)
			if err != nil {
				log.Printf("executeMapTask failed: %v", err)
				CallReportTask("Map", reply.MapTaskId, "Failed")
				return
			}
			reportReply, err := CallReportTask("Map", reply.MapTaskId, "Completed")
			if err != nil {
				log.Printf("CallReportTask failed: %v", err)
			}
			if reportReply.Success {
				for i := 0; i < nReduce; i++ {
					outputName := fmt.Sprintf("temp-mr-%v-%v-%v", reply.MapTaskId, attemptId, i)
					os.Rename(outputName, fmt.Sprintf("mr-%v-%v", reply.MapTaskId, i))
				}
			}
		} else if taskType == "Reduce" {
			err = executeReduceTask(reply.ReduceTaskId, attemptId, nMap, reducef)
			if err != nil {
				log.Printf("executeReduceTask failed: %v", err)
				CallReportTask("Reduce", reply.ReduceTaskId, "Failed")
				return
			}
			reportReply, err := CallReportTask("Reduce", reply.ReduceTaskId, "Completed")
			if err != nil {
				log.Printf("CallReportTask failed: %v", err)
			}
			if reportReply.Success {
				for i := 0; i < nMap; i++ {
					outputName := fmt.Sprintf("temp-mr-out-%v-%v", reply.ReduceTaskId, attemptId)
					os.Rename(outputName, fmt.Sprintf("mr-out-%v", reply.ReduceTaskId))
				}
			}
		}

	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}


func executeMapTask(mapTaskId int, attemptId int, filename string, nReduce int, mapf func(string, string) []KeyValue) error {
    
	intermediate := []KeyValue{}

	file, err := os.Open(filename)
	if err != nil {
		return fmt.Errorf("cannot open %v", filename)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		return fmt.Errorf("cannot read %v", filename)
	}
	file.Close()
	kva := mapf(filename, string(content))
	intermediate = append(intermediate, kva...)

	// 把 Map 输出的中间结果按 key 排序
	sort.Sort(ByKey(intermediate))

	// 把排序后的中间结果写入本地临时文件
	for i := 0; i < nReduce; i++ {

		outputName := fmt.Sprintf("temp-mr-%v-%v-%v", mapTaskId, attemptId, i)
		f, err := os.Create(outputName)
		if err != nil {
			return fmt.Errorf("cannot create %v", outputName)
		}
		defer f.Close()

		encoder := json.NewEncoder(f)
		for _, kv := range intermediate {
			if ihash(kv.Key) % nReduce == i {
				if err := encoder.Encode(kv); err != nil {
					return fmt.Errorf("cannot encode %v", kv)
				}
			}
		}
	}

	return nil
}

/*

这是一个错误版本

func executeReduceTask(reduceTaskId int, nMap int, reducef func(string, []string) string) error {
    
	// 读取所有 Map 任务的中间结果文件，按 key 分组，然后调用 reducef 函数进行归约。
	// 最后将归约结果写入本地文件。

	outputName := fmt.Sprintf("mr-out-%v", reduceTaskId)
	outputFile, err := os.Create(outputName)
	if err != nil {
		return fmt.Errorf("cannot create %v", outputName)
	}
	defer outputFile.Close()
	
	// encoder := json.NewEncoder(outputFile)

	for i := 0; i < nMap; i++ {

		intermediateName := fmt.Sprintf("mr-%v-%v", i, reduceTaskId)
		intermediateFile, err := os.Open(intermediateName)
		if err != nil {
			return fmt.Errorf("cannot open %v", intermediateName)
		}
		defer intermediateFile.Close()

		decoder := json.NewDecoder(intermediateFile)
		var key string
		values := []string{}

		for decoder.More() {
			
			var kv KeyValue
			if err := decoder.Decode(&kv); err != nil {
				return fmt.Errorf("cannot decode %v", kv)
			}
			if kv.Key != key {
				if key != "" {
					output := reducef(key, values)
					fmt.Fprintf(outputFile, "%v %v\n", key, output)
				}
				key = kv.Key
				values = []string{}
			}
			values = append(values, kv.Value)
		}

		if key != "" {
		    output := reducef(key, values)
			fmt.Fprintf(outputFile, "%v %v\n", key, output)
		}
	}

	return nil
	
}

*/

func executeReduceTask(reduceTaskId int, attemptId int, nMap int, reducef func(string, []string) string) error {
	var intermediate []KeyValue

	for mapTaskId := 0; mapTaskId < nMap; mapTaskId++ {
		name := fmt.Sprintf("mr-%d-%d", mapTaskId, reduceTaskId)
		file, err := os.Open(name)
		if err != nil {
			return fmt.Errorf("open %s: %w", name, err)
		}

		decoder := json.NewDecoder(file)
		for decoder.More() {
			var kv KeyValue
			if err := decoder.Decode(&kv); err != nil {
				file.Close()
				return fmt.Errorf("decode %s: %w", name, err)
			}
			intermediate = append(intermediate, kv)
		}
		if err := file.Close(); err != nil {
			return fmt.Errorf("close %s: %w", name, err)
		}
	}

	// 合并所有 Map 的同一分区后，再按 key 排序和分组。
	sort.Sort(ByKey(intermediate))

	outputName := fmt.Sprintf("temp-mr-out-%d-%d", reduceTaskId, attemptId)
	outputFile, err := os.Create(outputName)
	if err != nil {
		return fmt.Errorf("create %s: %w", outputName, err)
	}

	for i := 0; i < len(intermediate); {
		key := intermediate[i].Key
		var values []string
		j := i
		for j < len(intermediate) && intermediate[j].Key == key {
			values = append(values, intermediate[j].Value)
			j++
		}

		result := reducef(key, values)
		if _, err := fmt.Fprintf(outputFile, "%v %v\n", key, result); err != nil {
			outputFile.Close()
			return fmt.Errorf("write %s: %w", outputName, err)
		}

		i = j
	}

	if err := outputFile.Close(); err != nil {
		return fmt.Errorf("close %s: %w", outputName, err)
	}
	return nil
}


func CallRequestTask() (RequestTaskReply, error) {
	args := RequestTaskArgs{}
	reply := RequestTaskReply{}
	ok := call("Coordinator.RequestTask", &args, &reply)
	if ok {
		fmt.Printf("reply.Filename %v\n", reply.Filename)
		return reply, nil
	} 
	fmt.Printf("call failed!\n")
	return RequestTaskReply{}, fmt.Errorf("call failed")
}


func CallReportTask(taskType string, id int, status string) (ReportTaskReply, error) {

	args := ReportTaskArgs{
		Status:    status,
		TaskType:  taskType,
	}

	if taskType == "Map" {
		args.MapTaskId = id
		args.ReduceTaskId = -1
	} else if taskType == "Reduce" {
		args.MapTaskId = -1
		args.ReduceTaskId = id
	}

	reply := ReportTaskReply{}
	ok := call("Coordinator.ReportTask", &args, &reply)
	if ok {
		return reply, nil
	}
	return ReportTaskReply{}, fmt.Errorf("call failed")
}


// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")

	// 通过 Unix Domain Socket（Unix域套接字）与RPC服务端建立网络连接。
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	// 同步调用服务端注册的名为 rpcname 的方法。
	// 传入参数 args 的指针，并将服务端的返回结果反序列化到 reply 指向的对象中。
	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
