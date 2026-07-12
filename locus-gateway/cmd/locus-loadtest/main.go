// Command locus-loadtest is a manual load generator for the Locus API gateway
// (spec.txt §3 API Gateway, Phase 9): it opens many concurrent WebSocket
// status streams against a running gateway while goals are processed, then
// reports how many reached a terminal state within the timeout.
//
// Usage:
//
//	go run ./cmd/locus-loadtest --gateway ws://127.0.0.1:8080 \
//	    --token <user-token> --conns 500 --goals 50 --duration 30s
package main

import (
	"flag"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	var (
		gateway   = flag.String("gateway", "ws://127.0.0.1:8080", "gateway base URL (http or ws)")
		token     = flag.String("token", "", "bearer token (user scope)")
		conns     = flag.Int("conns", 200, "number of concurrent WebSocket streams")
		goals     = flag.Int("goals", 20, "number of goals to submit")
		duration  = flag.Duration("duration", 30*time.Second, "max time to wait for terminals")
		submitURL = flag.String("submit", "", "goal submission URL; defaults to <gateway>/api/v1/goals")
	)
	flag.Parse()

	base := *gateway
	if base == "" {
		log.Fatal("--gateway is required")
	}
	submit := *submitURL
	if submit == "" {
		submit = httpBase(base) + "/api/v1/goals"
	}

	// Submit goals up front so the gateway has work to stream.
	taskIDs := make([]string, 0, *goals)
	for i := 0; i < *goals; i++ {
		id, err := submitGoal(submit, *token, "load-test goal")
		if err != nil {
			log.Fatalf("submit goal %d: %v", i, err)
		}
		taskIDs = append(taskIDs, id)
	}
	if len(taskIDs) == 0 {
		log.Fatal("no goals submitted")
	}

	streamBase := wsBase(base)
	var wg sync.WaitGroup
	var mu sync.Mutex
	completed := 0
	failed := 0
	deadline := time.Now().Add(*duration)

	for i := 0; i < *conns; i++ {
		taskID := taskIDs[i%len(taskIDs)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			url := streamBase + "/api/v1/goals/" + taskID + "/stream"
			hdr := makeHdr(*token)
			conn, _, err := websocket.DefaultDialer.Dial(url, hdr)
			if err != nil {
				mu.Lock()
				failed++
				mu.Unlock()
				return
			}
			defer conn.Close()
			for {
				if time.Now().After(deadline) {
					return
				}
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				_, msg, err := conn.ReadMessage()
				if err != nil {
					return
				}
				var s struct {
					State string `json:"state"`
				}
				if err := unmarshal(msg, &s); err != nil {
					return
				}
				if s.State == "AGENT_STATE_COMPLETED" || s.State == "AGENT_STATE_FAILED" {
					mu.Lock()
					completed++
					mu.Unlock()
					return
				}
			}
		}()
	}

	wg.Wait()
	log.Printf("load test done: %d/%d streams reached a terminal state, %d failed to connect",
		completed, *conns, failed)
}
