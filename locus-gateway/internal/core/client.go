// Package core is the gateway's translation layer into the Locus Rust core
// (spec.txt §3 API Gateway, "Gateway → Locus core request translation").
//
// The gateway is a gRPC client of the locus-bus `TaskService` and
// `AgentControlService` (see proto/locus/v1/locus.proto). These thin methods
// map HTTP/WebSocket requests onto the typed core contract so the rest of the
// gateway never deals with raw gRPC.
package core

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "locus-gateway/internal/locuspb"
)

// Client is a gRPC client into a running Locus core.
type Client struct {
	conn *grpc.ClientConn
	task pb.TaskServiceClient
	ctrl pb.AgentControlServiceClient
}

// Dial connects to the Locus core gRPC endpoint (e.g. "127.0.0.1:50051").
// The connection is established lazily; the first RPC surfaces any dial error.
func Dial(endpoint string) (*Client, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("core endpoint is required")
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial locus core %q: %w", endpoint, err)
	}
	return &Client{
		conn: conn,
		task: pb.NewTaskServiceClient(conn),
		ctrl: pb.NewAgentControlServiceClient(conn),
	}, nil
}

// Close releases the underlying gRPC connection.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// SubmitGoal submits a goal as a task to the core and returns the assigned
// task/agent ids (locus-bus gRPC TaskService.SubmitTask).
func (c *Client) SubmitGoal(ctx context.Context, capability, goal, payload string) (taskID, agentID string, err error) {
	resp, err := c.task.SubmitTask(ctx, &pb.SubmitTaskRequest{
		Capability:  capability,
		Goal:        goal,
		PayloadJson: payload,
	})
	if err != nil {
		return "", "", fmt.Errorf("submit task: %w", err)
	}
	return resp.TaskId, resp.AgentId, nil
}

// Status returns the last known status of a previously submitted task.
func (c *Client) Status(ctx context.Context, taskID string) (*pb.GetTaskStatusResponse, error) {
	resp, err := c.task.GetTaskStatus(ctx, &pb.GetTaskStatusRequest{TaskId: taskID})
	if err != nil {
		return nil, fmt.Errorf("get task status: %w", err)
	}
	return resp, nil
}

// RegisterAgent registers a new agent with the core registry.
func (c *Client) RegisterAgent(ctx context.Context, name string, capabilities []string) (agentID string, err error) {
	resp, err := c.ctrl.RegisterAgent(ctx, &pb.RegisterAgentRequest{
		Name:         name,
		Capabilities: capabilities,
	})
	if err != nil {
		return "", fmt.Errorf("register agent: %w", err)
	}
	return resp.AgentId, nil
}

// DeregisterAgent removes an agent from the core registry.
func (c *Client) DeregisterAgent(ctx context.Context, agentID string) error {
	if _, err := c.ctrl.DeregisterAgent(ctx, &pb.DeregisterAgentRequest{AgentId: agentID}); err != nil {
		return fmt.Errorf("deregister agent: %w", err)
	}
	return nil
}

// TransitionAgent drives an agent's lifecycle FSM toward the given state.
func (c *Client) TransitionAgent(ctx context.Context, agentID string, to pb.AgentState) (pb.AgentState, error) {
	resp, err := c.ctrl.TransitionState(ctx, &pb.TransitionStateRequest{
		AgentId: agentID,
		To:      to,
	})
	if err != nil {
		return pb.AgentState_AGENT_STATE_UNSPECIFIED, fmt.Errorf("transition state: %w", err)
	}
	return resp.State, nil
}
