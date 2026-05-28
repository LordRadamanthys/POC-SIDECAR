package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	kafka "github.com/segmentio/kafka-go"
	"google.golang.org/grpc"

	pb "poc/sidecar/gen/sidecar"
)

// Hub broadcasts config updates to all active WatchConfig streams.
type Hub struct {
	mu       sync.RWMutex
	channels map[string]chan *pb.ConfigResponse
}

func newHub() *Hub {
	return &Hub{channels: make(map[string]chan *pb.ConfigResponse)}
}

func (h *Hub) register(id string) chan *pb.ConfigResponse {
	ch := make(chan *pb.ConfigResponse, 8)
	h.mu.Lock()
	h.channels[id] = ch
	h.mu.Unlock()
	return ch
}

func (h *Hub) unregister(id string) {
	h.mu.Lock()
	if ch, ok := h.channels[id]; ok {
		close(ch)
		delete(h.channels, id)
	}
	h.mu.Unlock()
}

func (h *Hub) broadcast(cfg *pb.ConfigResponse) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, ch := range h.channels {
		select {
		case ch <- cfg:
		default:
		}
	}
}

// server implements SidecarServiceServer.
type server struct {
	pb.UnimplementedSidecarServiceServer
	rdb *redis.Client
	hub *Hub
}

func (s *server) GetConfig(ctx context.Context, _ *pb.GetConfigRequest) (*pb.ConfigResponse, error) {
	return s.loadFromRedis(ctx)
}

func (s *server) WatchConfig(_ *pb.WatchConfigRequest, stream pb.SidecarService_WatchConfigServer) error {
	id := fmt.Sprintf("%d", time.Now().UnixNano())
	ch := s.hub.register(id)
	defer s.hub.unregister(id)

	// Send current config immediately on connect.
	initial, err := s.loadFromRedis(stream.Context())
	if err != nil {
		return err
	}
	if err := stream.Send(initial); err != nil {
		return err
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case cfg, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(cfg); err != nil {
				return err
			}
		}
	}
}

func (s *server) loadFromRedis(ctx context.Context) (*pb.ConfigResponse, error) {
	val, err := s.rdb.Get(ctx, "config:use_api_a").Result()
	if err == redis.Nil {
		return &pb.ConfigResponse{UseApiA: true, UpdatedAt: time.Now().UnixMilli()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.ConfigResponse{
		UseApiA:   val == "true",
		UpdatedAt: time.Now().UnixMilli(),
	}, nil
}

type kafkaEvent struct {
	UseApiA bool `json:"use_api_a"`
}

func runKafkaConsumer(brokers, topic string, rdb *redis.Client, hub *Hub) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{brokers},
		Topic:       topic,
		GroupID:     "sidecar",
		MinBytes:    1,
		MaxBytes:    10e6,
		MaxWait:     500 * time.Millisecond,
		StartOffset: kafka.LastOffset,
	})
	defer r.Close()

	log.Printf("[sidecar] kafka consumer started — brokers=%s topic=%s", brokers, topic)
	ctx := context.Background()

	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			log.Printf("[sidecar] kafka read error: %v — retrying in 2s", err)
			time.Sleep(2 * time.Second)
			continue
		}

		var ev kafkaEvent
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			log.Printf("[sidecar] invalid message: %s — skipping", m.Value)
			continue
		}

		val := "false"
		if ev.UseApiA {
			val = "true"
		}
		if err := rdb.Set(ctx, "config:use_api_a", val, 0).Err(); err != nil {
			log.Printf("[sidecar] redis set error: %v", err)
			continue
		}

		cfg := &pb.ConfigResponse{UseApiA: ev.UseApiA, UpdatedAt: time.Now().UnixMilli()}
		hub.broadcast(cfg)
		log.Printf("[sidecar] config updated → use_api_a=%v", ev.UseApiA)
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	kafkaBrokers := getenv("KAFKA_BROKERS", "localhost:9092")
	kafkaTopic := getenv("KAFKA_TOPIC", "parameters")
	redisAddr := getenv("REDIS_ADDR", "localhost:6379")
	grpcPort := getenv("GRPC_PORT", "50051")

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx := context.Background()

	// Wait for Redis to be ready.
	for i := 0; i < 10; i++ {
		if err := rdb.Ping(ctx).Err(); err == nil {
			break
		}
		log.Printf("[sidecar] waiting for redis...")
		time.Sleep(2 * time.Second)
	}
	log.Printf("[sidecar] redis connected — addr=%s", redisAddr)

	hub := newHub()

	go runKafkaConsumer(kafkaBrokers, kafkaTopic, rdb, hub)

	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("[sidecar] listen error: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterSidecarServiceServer(s, &server{rdb: rdb, hub: hub})

	log.Printf("[sidecar] gRPC server listening on :%s", grpcPort)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("[sidecar] serve error: %v", err)
	}
}
