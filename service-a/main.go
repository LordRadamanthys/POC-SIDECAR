package main

import (
	"context"
	"io"
	"log"
	"os"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "poc/service-a/gen/sidecar"
)

type config struct {
	UseApiA bool
}

var currentConfig atomic.Pointer[config]

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// dialSidecar retries until the sidecar gRPC server is reachable.
func dialSidecar(addr string) *grpc.ClientConn {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	for i := 1; i <= 15; i++ {
		conn, err := grpc.NewClient(addr, opts...)
		if err == nil {
			// Verify the connection is actually usable with a quick ping.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			c := pb.NewSidecarServiceClient(conn)
			_, pingErr := c.GetConfig(ctx, &pb.GetConfigRequest{})
			cancel()
			if pingErr == nil {
				log.Printf("[service-a] sidecar connected — addr=%s", addr)
				return conn
			}
			conn.Close()
		}
		log.Printf("[service-a] waiting for sidecar (attempt %d/15)...", i)
		time.Sleep(2 * time.Second)
	}
	log.Fatalf("[service-a] could not connect to sidecar at %s", addr)
	return nil
}

// watchConfig opens a streaming WatchConfig call and updates currentConfig on each message.
// Reconnects automatically if the stream drops.
func watchConfig(addr string) {
	for {
		conn := dialSidecar(addr)
		client := pb.NewSidecarServiceClient(conn)

		stream, err := client.WatchConfig(context.Background(), &pb.WatchConfigRequest{})
		if err != nil {
			log.Printf("[service-a] WatchConfig error: %v — reconnecting...", err)
			conn.Close()
			time.Sleep(2 * time.Second)
			continue
		}

		log.Printf("[service-a] WatchConfig stream open")
		for {
			msg, err := stream.Recv()
			if err == io.EOF || err != nil {
				log.Printf("[service-a] stream closed (%v) — reconnecting...", err)
				break
			}
			currentConfig.Store(&config{UseApiA: msg.UseApiA})
			log.Printf("[service-a] config update received → use_api_a=%v", msg.UseApiA)
		}
		conn.Close()
		time.Sleep(2 * time.Second)
	}
}

func main() {
	sidecarAddr := getenv("SIDECAR_ADDR", "localhost:50051")
	serviceName := getenv("SERVICE_NAME", "service-a")

	// Default config before sidecar responds.
	currentConfig.Store(&config{UseApiA: true})

	go watchConfig(sidecarAddr)

	// Give the watch goroutine a moment to get the initial config.
	time.Sleep(500 * time.Millisecond)

	log.Printf("[%s] started — simulating API calls every 3s", serviceName)

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		cfg := currentConfig.Load()
		if cfg.UseApiA {
			log.Printf("[%s] → chamei API A", serviceName)
		} else {
			log.Printf("[%s] → chamei API B", serviceName)
		}
	}
}
