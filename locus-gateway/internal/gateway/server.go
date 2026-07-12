package gateway

import (
	"net/http"
	"time"

	"locus-gateway/internal/core"
)

// Config configures the HTTP/WebSocket gateway.
type Config struct {
	// Addr is the listen address, e.g. ":8080".
	Addr string
	// PollInterval is how often a status stream re-queries the core.
	PollInterval time.Duration
	// Auth is the AuthN/AuthZ policy; nil disables auth (open gateway).
	Auth *AuthConfig
}

// Gateway is the API gateway fronting the Locus core.
type Gateway struct {
	cfg  Config
	core *core.Client
	auth *AuthConfig
}

// New constructs a Gateway that translates requests into calls against the
// given Locus core client.
func New(coreClient *core.Client, cfg Config) *Gateway {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	auth := cfg.Auth
	if auth == nil {
		auth = NewAuth(false, nil)
	}
	return &Gateway{cfg: cfg, core: coreClient, auth: auth}
}

// Handler returns the configured HTTP handler (useful for tests with httptest).
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()

	// Health probe (unauthenticated).
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})

	// Goal submission + status (end-user scope).
	mux.HandleFunc("/api/v1/goals", g.auth.Require(RoleUser, g.handleSubmitGoal))
	mux.HandleFunc("/api/v1/goals/", g.auth.Require(RoleUser, g.handleGoalByID))

	// Agent control (operator scope).
	mux.HandleFunc("/api/v1/agents", g.auth.Require(RoleAdmin, g.handleRegisterAgent))
	mux.HandleFunc("/api/v1/agents/", g.auth.Require(RoleAdmin, g.handleAgentByID))

	return mux
}

// Serve starts the gateway HTTP server and blocks until it exits.
func (g *Gateway) Serve() error {
	srv := &http.Server{
		Addr:              g.cfg.Addr,
		Handler:           g.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	return srv.ListenAndServe()
}
