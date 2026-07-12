package tests

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"locus-gateway/internal/core"
	"locus-gateway/internal/gateway"
	pb "locus-gateway/internal/locuspb"
)

// ---------------------------------------------------------------------------
// In-process fake Locus core (implements the generated gRPC server interfaces)
// so the gateway's translation layer can be exercised without the Rust binary.
// ---------------------------------------------------------------------------

type fakeCore struct {
	pb.UnimplementedTaskServiceServer
	pb.UnimplementedAgentControlServiceServer

	mu       sync.Mutex
	tasks    map[string]*pb.GetTaskStatusResponse
	agents   map[string]bool
	calls    map[string]int // per-task GetTaskStatus call count (drives state fwd)
	nextTask int
	nextAgnt int
}

var advanceStates = []pb.AgentState{
	pb.AgentState_AGENT_STATE_IDLE,
	pb.AgentState_AGENT_STATE_THINKING,
	pb.AgentState_AGENT_STATE_TOOL_USING,
	pb.AgentState_AGENT_STATE_COMPLETED,
}

func newFakeCore() *fakeCore {
	return &fakeCore{
		tasks:  map[string]*pb.GetTaskStatusResponse{},
		agents: map[string]bool{},
		calls:  map[string]int{},
	}
}

func (f *fakeCore) SubmitTask(_ context.Context, req *pb.SubmitTaskRequest) (*pb.SubmitTaskResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextTask++
	id := fmt.Sprintf("task-%d", f.nextTask)
	f.tasks[id] = &pb.GetTaskStatusResponse{
		TaskId:  id,
		AgentId: "agent-1",
		State:   pb.AgentState_AGENT_STATE_IDLE,
		Detail:  &req.Goal,
	}
	return &pb.SubmitTaskResponse{TaskId: id, AgentId: "agent-1"}, nil
}

func (f *fakeCore) GetTaskStatus(_ context.Context, req *pb.GetTaskStatusRequest) (*pb.GetTaskStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.tasks[req.TaskId]
	if !ok {
		return nil, fmt.Errorf("unknown task %s", req.TaskId)
	}
	// Advance the lifecycle a step on each poll so streams terminate.
	n := f.calls[req.TaskId]
	f.calls[req.TaskId] = n + 1
	idx := n
	if idx >= len(advanceStates) {
		idx = len(advanceStates) - 1
	}
	st.State = advanceStates[idx]
	return st, nil
}

func (f *fakeCore) RegisterAgent(_ context.Context, req *pb.RegisterAgentRequest) (*pb.RegisterAgentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextAgnt++
	id := fmt.Sprintf("agent-%d", f.nextAgnt)
	f.agents[id] = true
	return &pb.RegisterAgentResponse{AgentId: id}, nil
}

func (f *fakeCore) DeregisterAgent(_ context.Context, req *pb.DeregisterAgentRequest) (*pb.DeregisterAgentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.agents, req.AgentId)
	return &pb.DeregisterAgentResponse{}, nil
}

func (f *fakeCore) TransitionState(_ context.Context, req *pb.TransitionStateRequest) (*pb.TransitionStateResponse, error) {
	return &pb.TransitionStateResponse{State: req.To}, nil
}

// startFakeCore serves the fake on a loopback port and returns its address.
func startFakeCore(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	fc := newFakeCore()
	pb.RegisterTaskServiceServer(srv, fc)
	pb.RegisterAgentControlServiceServer(srv, fc)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// startGateway wires the fake core to an httptest gateway server with auth on.
func startGateway(t *testing.T, coreAddr string) *httptest.Server {
	t.Helper()
	client, err := core.Dial(coreAddr)
	if err != nil {
		t.Fatalf("dial core: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	auth := gateway.NewAuth(true, map[string]gateway.Role{
		"user-token":  gateway.RoleUser,
		"admin-token": gateway.RoleAdmin,
	})
	gw := gateway.New(client, gateway.Config{PollInterval: 20 * time.Millisecond, Auth: auth})
	return httptest.NewServer(gw.Handler())
}

func TestSubmitAndStatus(t *testing.T) {
	ts := startGateway(t, startFakeCore(t))
	defer ts.Close()

	// Submit a goal as an end-user.
	body := `{"capability":"research","goal":"find the answer"}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/goals", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer user-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit status = %d, want 202", resp.StatusCode)
	}
	var submitted struct {
		TaskID  string `json:"task_id"`
		AgentID string `json:"agent_id"`
	}
	mustDecode(t, resp, &submitted)
	if submitted.TaskID == "" {
		t.Fatal("empty task_id")
	}

	// Fetch its status.
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/api/v1/goals/"+submitted.TaskID, nil)
	req.Header.Set("Authorization", "Bearer user-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	var status struct {
		TaskID string `json:"task_id"`
		State  string `json:"state"`
	}
	mustDecode(t, resp, &status)
	if status.TaskID != submitted.TaskID {
		t.Fatalf("status task_id = %q, want %q", status.TaskID, submitted.TaskID)
	}
}

func TestAuthEnforcement(t *testing.T) {
	ts := startGateway(t, startFakeCore(t))
	defer ts.Close()

	// No token -> 401.
	if code := doStatus(t, ts, "", "/api/v1/goals/whatever"); code != http.StatusUnauthorized {
		t.Fatalf("no-token code = %d, want 401", code)
	}
	// User token on operator-only endpoint -> 403.
	if code := doStatus(t, ts, "user-token", "/api/v1/agents"); code != http.StatusForbidden {
		t.Fatalf("user-on-admin code = %d, want 403", code)
	}
	// Admin token on operator endpoint -> 201.
	body := `{"name":"researcher","capabilities":["web_search"]}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/agents", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer admin-token")
	resp, _ := http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("admin register code = %d, want 201", resp.StatusCode)
	}
}

func TestAgentRegisterAndTransition(t *testing.T) {
	ts := startGateway(t, startFakeCore(t))
	defer ts.Close()

	body := `{"name":"coder","capabilities":["code_exec"]}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/agents", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer admin-token")
	resp, _ := http.DefaultClient.Do(req)
	var reg struct {
		AgentID string `json:"agent_id"`
	}
	mustDecode(t, resp, &reg)
	if reg.AgentID == "" {
		t.Fatal("empty agent_id")
	}

	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/api/v1/agents/"+reg.AgentID+"/transition", strings.NewReader(`{"to_state":"THINKING"}`))
	req.Header.Set("Authorization", "Bearer admin-token")
	resp, _ = http.DefaultClient.Do(req)
	var tr struct {
		State string `json:"state"`
	}
	mustDecode(t, resp, &tr)
	if tr.State != "AGENT_STATE_THINKING" {
		t.Fatalf("transition state = %q, want AGENT_STATE_THINKING", tr.State)
	}
}

func TestStreamWebSocket(t *testing.T) {
	ts := startGateway(t, startFakeCore(t))
	defer ts.Close()

	taskID := submitGoal(t, ts, "user-token", "research", "go")
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/goals/" + taskID + "/stream"

	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer user-token")
	conn, _, err := dialWS(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer conn.Close()

	deadline := time.After(5 * time.Second)
	var last string
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("ws read: %v", err)
		}
		var s struct {
			State string `json:"state"`
		}
		if err := jsonUnmarshal(msg, &s); err != nil {
			t.Fatalf("ws json: %v", err)
		}
		last = s.State
		if s.State == "AGENT_STATE_COMPLETED" {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("stream did not reach COMPLETED, last=%q", last)
		default:
		}
	}
	if last != "AGENT_STATE_COMPLETED" {
		t.Fatalf("final state = %q, want COMPLETED", last)
	}
}

// TestConcurrentWebSockets is the load test: the gateway must hold many
// concurrent WebSocket status streams while the core processes goals
// (spec.txt §3 API Gateway, Phase 9 load test).
func TestConcurrentWebSockets(t *testing.T) {
	ts := startGateway(t, startFakeCore(t))
	defer ts.Close()

	const conns = 200
	tasks := make([]string, conns)
	for i := 0; i < conns; i++ {
		tasks[i] = submitGoal(t, ts, "user-token", "research", fmt.Sprintf("goal-%d", i))
	}

	var wg sync.WaitGroup
	errs := make(chan error, conns)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func(taskID string) {
			defer wg.Done()
			wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/goals/" + taskID + "/stream"
			hdr := http.Header{}
			hdr.Set("Authorization", "Bearer user-token")
			conn, _, err := dialWS(wsURL, hdr)
			if err != nil {
				errs <- fmt.Errorf("dial %s: %w", taskID, err)
				return
			}
			defer conn.Close()

			deadline := time.After(10 * time.Second)
			for {
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				_, msg, err := conn.ReadMessage()
				if err != nil {
					errs <- fmt.Errorf("read %s: %w", taskID, err)
					return
				}
				var s struct {
					State string `json:"state"`
				}
				if err := jsonUnmarshal(msg, &s); err != nil {
					errs <- fmt.Errorf("json %s: %w", taskID, err)
					return
				}
				if s.State == "AGENT_STATE_COMPLETED" {
					return
				}
				select {
				case <-deadline:
					errs <- fmt.Errorf("timeout %s", taskID)
					return
				default:
				}
			}
		}(tasks[i])
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

// --- test helpers -----------------------------------------------------------

func doStatus(t *testing.T, ts *httptest.Server, token, path string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func submitGoal(t *testing.T, ts *httptest.Server, token, capability, goal string) string {
	t.Helper()
	body := fmt.Sprintf(`{"capability":%q,"goal":%q}`, capability, goal)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/goals", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit status = %d, want 202", resp.StatusCode)
	}
	var s struct {
		TaskID string `json:"task_id"`
	}
	mustDecode(t, resp, &s)
	return s.TaskID
}
