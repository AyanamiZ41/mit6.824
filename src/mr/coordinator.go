package mr

import (
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type taskState int

const (
	idle taskState = iota
	inProgress
	completed
)

type phase int

const (
	mapPhase phase = iota
	reducePhase
	allDone
)

type taskInfo struct {
	state     taskState
	startTime time.Time
	filename  string
}
type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	phase       phase
	mapTasks    []taskInfo
	reduceTasks []taskInfo
	nMap        int
	nReduce     int
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.phase {
	case mapPhase:
		for i, t := range c.mapTasks {
			if t.state == idle || t.state == inProgress && time.Now().Sub(t.startTime) > time.Second*10 {
				reply.Filename = t.filename
				reply.Type = MapTask
				reply.TaskID = i
				reply.NReduce = c.nReduce
				c.mapTasks[i].state = inProgress
				c.mapTasks[i].startTime = time.Now()
				return nil
			}
		}
		reply.Type = WaitTask
	case reducePhase:
		for i, t := range c.reduceTasks {
			if t.state == idle || t.state == inProgress && time.Now().Sub(t.startTime) > time.Second*10 {
				reply.Type = ReduceTask
				reply.TaskID = i
				reply.NMap = c.nMap
				c.reduceTasks[i].state = inProgress
				c.reduceTasks[i].startTime = time.Now()
				return nil
			}
		}
		reply.Type = WaitTask
	case allDone:
		reply.Type = ExitTask
	}
	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := args.TaskID
	switch c.phase {
	case mapPhase:
		if args.Type != MapTask {
			return nil
		}
		c.mapTasks[i].state = completed
		done := true
		for _, t := range c.mapTasks {
			if t.state != completed {
				done = false
				break
			}
		}
		if done {
			c.phase = reducePhase
		}
	case reducePhase:
		if args.Type != ReduceTask {
			return nil
		}
		c.reduceTasks[i].state = completed
		done := true
		for _, t := range c.reduceTasks {
			if t.state != completed {
				done = false
				break
			}
		}
		if done {
			c.phase = allDone
		}
	case allDone:
		return nil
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
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false
	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == allDone {
		ret = true
	}
	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		phase:       mapPhase,
		mapTasks:    make([]taskInfo, len(files)),
		reduceTasks: make([]taskInfo, nReduce),
		nMap:        len(files),
		nReduce:     nReduce,
	}
	// Your code here.
	for i, f := range files {
		c.mapTasks[i] = taskInfo{state: idle, filename: f}
	}
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = taskInfo{state: idle}
	}
	c.server()
	return &c
}
