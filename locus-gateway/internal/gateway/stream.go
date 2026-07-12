package gateway

import (
	"net/http"
	"time"

	"github.com/gorilla/websocket"

	pb "locus-gateway/internal/locuspb"
)

var upgrader = websocket.Upgrader{
	// Dev-friendly: accept any origin. Lock this down (or require an explicit
	// allowed-origin list) before exposing the gateway publicly.
	CheckOrigin: func(r *http.Request) bool { return true },
}

func isTerminalState(s pb.AgentState) bool {
	return s == pb.AgentState_AGENT_STATE_COMPLETED || s == pb.AgentState_AGENT_STATE_FAILED
}

// streamGoal upgrades the connection to WebSocket and pushes goal status
// updates until the task reaches a terminal state or the client disconnects
// (spec.txt §3 API Gateway, "streaming status").
func (g *Gateway) streamGoal(w http.ResponseWriter, r *http.Request, taskID string) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade already wrote the error response
	}
	defer conn.Close()

	// Read pump: returns when the client closes (so we stop polling).
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(g.cfg.PollInterval)
	defer ticker.Stop()

	emit := func() (terminal bool) {
		resp, err := g.core.Status(r.Context(), taskID)
		if err != nil {
			_ = conn.WriteJSON(map[string]any{"error": "core status error: " + err.Error()})
			return false
		}
		_ = conn.WriteJSON(statusResponse{
			TaskID:  resp.TaskId,
			AgentID: resp.AgentId,
			State:   agentStateName(resp.State),
			Detail:  resp.Detail,
		})
		return isTerminalState(resp.State)
	}

	// Emit immediately, then on each poll tick.
	if emit() {
		return
	}
	for {
		select {
		case <-closed:
			return
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if emit() {
				return
			}
		}
	}
}
