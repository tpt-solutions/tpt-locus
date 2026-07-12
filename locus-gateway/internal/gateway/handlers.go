package gateway

import (
	"net/http"
	"strings"

	pb "locus-gateway/internal/locuspb"
)

type submitGoalRequest struct {
	Capability  string `json:"capability"`
	Goal        string `json:"goal"`
	PayloadJSON string `json:"payload_json,omitempty"`
}

type goalResponse struct {
	TaskID  string `json:"task_id"`
	AgentID string `json:"agent_id"`
}

type statusResponse struct {
	TaskID  string  `json:"task_id"`
	AgentID string  `json:"agent_id"`
	State   string  `json:"state"`
	Detail  *string `json:"detail,omitempty"`
}

type registerAgentRequest struct {
	Name         string   `json:"name"`
	Capabilities []string `json:"capabilities"`
}

type agentResponse struct {
	AgentID string `json:"agent_id"`
}

type transitionRequest struct {
	ToState string `json:"to_state"`
}

type transitionResponse struct {
	State string `json:"state"`
}

// stateName normalizes a core enum to its proto name (e.g. "THINKING").
func agentStateName(s pb.AgentState) string { return s.String() }

// parseState maps a string (proto name, with or without the "AGENT_STATE_"
// prefix, or an integer) to a core AgentState.
func parseState(raw string) (pb.AgentState, bool) {
	raw = strings.TrimSpace(strings.ToUpper(raw))
	if raw == "" {
		return pb.AgentState_AGENT_STATE_UNSPECIFIED, false
	}
	if v, ok := pb.AgentState_value[raw]; ok {
		return pb.AgentState(v), true
	}
	// Allow the friendly short form, e.g. "THINKING" -> "AGENT_STATE_THINKING".
	if !strings.HasPrefix(raw, "AGENT_STATE_") {
		if v, ok := pb.AgentState_value["AGENT_STATE_"+raw]; ok {
			return pb.AgentState(v), true
		}
	}
	return pb.AgentState_AGENT_STATE_UNSPECIFIED, false
}

func (g *Gateway) handleSubmitGoal(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req submitGoalRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Goal == "" {
		writeError(w, http.StatusBadRequest, "goal is required")
		return
	}
	if req.Capability == "" {
		req.Capability = "goal" // wildcard-ish default capability
	}
	taskID, agentID, err := g.core.SubmitGoal(r.Context(), req.Capability, req.Goal, req.PayloadJSON)
	if err != nil {
		writeError(w, http.StatusBadGateway, "core rejected goal: "+err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, goalResponse{TaskID: taskID, AgentID: agentID})
}

func (g *Gateway) handleGoalByID(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/goals/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeError(w, http.StatusBadRequest, "goal id required")
		return
	}
	id := parts[0]

	// .../stream -> WebSocket status stream.
	if len(parts) >= 2 && parts[1] == "stream" {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		g.streamGoal(w, r, id)
		return
	}

	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	resp, err := g.core.Status(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusBadGateway, "core status error: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{
		TaskID:  resp.TaskId,
		AgentID: resp.AgentId,
		State:   agentStateName(resp.State),
		Detail:  resp.Detail,
	})
}

func (g *Gateway) handleRegisterAgent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req registerAgentRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	agentID, err := g.core.RegisterAgent(r.Context(), req.Name, req.Capabilities)
	if err != nil {
		writeError(w, http.StatusBadGateway, "core register error: "+err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, agentResponse{AgentID: agentID})
}

func (g *Gateway) handleAgentByID(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/agents/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeError(w, http.StatusBadRequest, "agent id required")
		return
	}
	id := parts[0]

	// .../transition -> drive the FSM.
	if len(parts) >= 2 && parts[1] == "transition" {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		var req transitionRequest
		if !decodeJSON(w, r, &req) {
			return
		}
		to, ok := parseState(req.ToState)
		if !ok {
			writeError(w, http.StatusBadRequest, "unknown agent state: "+req.ToState)
			return
		}
		state, err := g.core.TransitionAgent(r.Context(), id, to)
		if err != nil {
			writeError(w, http.StatusBadGateway, "core transition error: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, transitionResponse{State: agentStateName(state)})
		return
	}

	// DELETE ... -> deregister.
	if r.Method == http.MethodDelete {
		if err := g.core.DeregisterAgent(r.Context(), id); err != nil {
			writeError(w, http.StatusBadGateway, "core deregister error: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deregistered": id})
		return
	}

	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}
