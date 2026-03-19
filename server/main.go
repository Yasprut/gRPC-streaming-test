package main

import (
	"context"
	"log"
	"net"
	"sync"

	pb "grpc-task-manager/grpc-task-manager/proto"

	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedTaskServiceServer

	mu      sync.Mutex
	tasks   []*pb.Task
	clients map[int]chan *pb.Task
	nextID  int
}

func newServer() *server {
	return &server{
		tasks:   []*pb.Task{},
		clients: make(map[int]chan *pb.Task),
	}
}

func (s *server) CreateTask(ctx context.Context, req *pb.TaskRequest) (*pb.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextID++
	task := &pb.Task{
		Id:    int32(s.nextID),
		Title: req.Title,
	}

	s.tasks = append(s.tasks, task)

	for _, ch := range s.clients {
		ch <- task
	}

	return task, nil
}

func (s *server) GetTasks(ctx context.Context, _ *pb.Empty) (*pb.TaskList, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return &pb.TaskList{Tasks: s.tasks}, nil
}

func (s *server) StreamTasks(_ *pb.Empty, stream pb.TaskService_StreamTasksServer) error {
	id := len(s.clients) + 1
	ch := make(chan *pb.Task, 10)

	s.mu.Lock()
	s.clients[id] = ch
	s.mu.Unlock()

	log.Println("Client subscribed")

	defer func() {
		s.mu.Lock()
		delete(s.clients, id)
		s.mu.Unlock()
		close(ch)
		log.Println("Client unsubscribed")
	}()

	for {
		select {
		case task := <-ch:
			if err := stream.Send(task); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterTaskServiceServer(grpcServer, newServer())

	log.Println("Server started on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
