package main

import (
	"context"
	"log"
	"time"

	pb "grpc-task-manager/grpc-task-manager/proto"

	"google.golang.org/grpc"
)

func main() {
	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	client := pb.NewTaskServiceClient(conn)

	go func() {
		stream, err := client.StreamTasks(context.Background(), &pb.Empty{})
		if err != nil {
			log.Fatal(err)
		}

		for {
			task, err := stream.Recv()
			if err != nil {
				log.Println("Stream ended:", err)
				return
			}
			log.Println("New task:", task.Title)
		}
	}()

	time.Sleep(1 * time.Second)

	for i := 1; i <= 3; i++ {
		_, err := client.CreateTask(context.Background(), &pb.TaskRequest{
			Title: "Task" + string(rune(i+'0')),
		})
		if err != nil {
			log.Fatal(err)
		}
		time.Sleep(1 * time.Second)
	}

	time.Sleep(5 * time.Second)
}
