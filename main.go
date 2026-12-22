package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync/atomic"

	pb "p2pchat/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Stream interface {
	Send(*pb.Message) error
	Recv() (*pb.Message, error)
}

// Common chat logic for both client and server.
func chat(stream Stream, name string) error {
	done := make(chan error, 2)

	// Receive messages.
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				done <- err
				return
			}

			fmt.Printf("[%s] %s: %s\n",
				msg.GetSentAt().AsTime().Local().
					Format("2006-01-02 15:04:05"),
				msg.GetSender(),
				msg.GetText(),
			)
		}
	}()

	// Send messages.
	go func() {
		scanner := bufio.NewScanner(os.Stdin)

		for scanner.Scan() {
			text := scanner.Text()
			if text == "" {
				continue
			}

			err := stream.Send(&pb.Message{
				Sender: name,
				SentAt: timestamppb.Now(),
				Text:   text,
			})

			if err != nil {
				done <- err
				return
			}
		}

		done <- scanner.Err()
	}()

	err := <-done
	if err == io.EOF {
		return nil
	}

	return err
}

type Server struct {
	pb.UnimplementedChatServer

	name   string
	active atomic.Bool
	done   chan struct{}
}

func (s *Server) Connect(stream pb.Chat_ConnectServer) error {
	if !s.active.CompareAndSwap(false, true) {
		return status.Error(
			codes.ResourceExhausted,
			"peer already connected",
		)
	}

	defer close(s.done)

	fmt.Println("* peer connected")

	return chat(stream, s.name)
}

func serve(name string, port int) error {
	listener, err := net.Listen(
		"tcp",
		fmt.Sprintf(":%d", port),
	)
	if err != nil {
		return err
	}
	defer listener.Close()

	server := grpc.NewServer()
	defer server.Stop()

	peer := &Server{
		name: name,
		done: make(chan struct{}),
	}

	pb.RegisterChatServer(server, peer)

	fmt.Printf("* listening on %s\n", listener.Addr())

	errs := make(chan error, 1)

	go func() {
		errs <- server.Serve(listener)
	}()

	select {
	case <-peer.done:
		server.GracefulStop()
		return nil
	case err := <-errs:
		return err
	}
}

func connect(name, host string, port int) error {
	address := net.JoinHostPort(host, strconv.Itoa(port))

	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
		grpc.WithNoProxy(),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := pb.NewChatClient(conn)

	stream, err := client.Connect(ctx)
	if err != nil {
		return err
	}
	defer stream.CloseSend()

	fmt.Printf("* connecting to %s\n", address)

	return chat(stream, name)
}

func main() {
	name := flag.String("name", "", "your username")
	peer := flag.String("peer", "", "peer address")
	port := flag.Int("port", 50051, "peer or listening port")

	flag.Parse()

	if *name == "" {
		log.Fatal("username is required")
	}

	var err error

	if *peer == "" {
		err = serve(*name, *port)
	} else {
		err = connect(*name, *peer, *port)
	}

	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("* chat closed")
}
