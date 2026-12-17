package mr

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sort"
	"time"
)
import "net/rpc"
import "hash/fnv"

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

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	for {
		args1 := GetTaskArgs{}
		reply1 := GetTaskReply{}
		ok := call("Coordinator.GetTask", &args1, &reply1)
		if !ok {
			return
		}
		switch reply1.Type {
		case MapTask:
			doMap(mapf, reply1.TaskID, reply1.NReduce, reply1.Filename)
		case ReduceTask:
			doReduce(reducef, reply1.TaskID, reply1.NMap)
		case WaitTask:
			time.Sleep(1 * time.Second)
			continue
		case ExitTask:
			return
		}
		args2 := ReportTaskArgs{
			TaskID: reply1.TaskID,
			Type:   reply1.Type,
		}
		reply2 := ReportTaskReply{}
		call("Coordinator.ReportTask", &args2, &reply2)
	}
}

func doMap(mapf func(string, string) []KeyValue, id int, nReduce int, filename string) {
	content, err := os.ReadFile(filename)
	if err != nil {
		log.Fatalf("cannot read %v: %v", filename, err)
	}
	kva := mapf(filename, string(content))
	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		y := ihash(kv.Key) % nReduce
		buckets[y] = append(buckets[y], kv)
	}
	for i := 0; i < nReduce; i++ {
		tmpFile, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			log.Fatalf("cannot create temp file: %v", err)
		}
		enc := json.NewEncoder(tmpFile)
		if err := enc.Encode(buckets[i]); err != nil {
			log.Fatalf("cannot encode kv: %v", err)
		}
		tmpFile.Close()
		oname := fmt.Sprintf("mr-%d-%d", id, i)
		if err := os.Rename(tmpFile.Name(), oname); err != nil {
			log.Fatalf("cannot rename %v to %v: %v", tmpFile.Name(), oname, err)
		}
	}
}

func doReduce(reducef func(string, []string) string, id int, nMap int) {
	kva := []KeyValue{}
	for i := 0; i < nMap; i++ {
		iname := fmt.Sprintf("mr-%d-%d", i, id)
		file, err := os.Open(iname)
		if err != nil {
			log.Fatalf("cannot open %v: %v", iname, err)
		}
		dec := json.NewDecoder(file)
		kvaTmp := []KeyValue{}
		if err := dec.Decode(&kvaTmp); err != nil {
			log.Fatalf("cannot decode %v: %v", iname, err)
		}
		kva = append(kva, kvaTmp...)
		file.Close()
	}
	sort.Slice(kva, func(i, j int) bool {
		return kva[i].Key < kva[j].Key
	})
	tmpFile, err := os.CreateTemp(".", "mr-out-tmp-*")
	if err != nil {
		log.Fatalf("cannot create temp file: %v", err)
	}
	i := 0
	for i < len(kva) {
		values := []string{}
		j := i + 1
		for j < len(kva) && kva[i].Key == kva[j].Key {
			j++
		}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)
		fmt.Fprintf(tmpFile, "%v %v\n", kva[i].Key, output)
		i = j
	}
	tmpFile.Close()
	oname := fmt.Sprintf("mr-out-%d", id)
	if err := os.Rename(tmpFile.Name(), oname); err != nil {
		log.Fatalf("cannot rename %v to %v: %v", tmpFile.Name(), oname, err)
	}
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
	call("Coordinator.Example", &args, &reply)

	// reply.Y should be 100.
	fmt.Printf("reply.Y %v\n", reply.Y)
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
