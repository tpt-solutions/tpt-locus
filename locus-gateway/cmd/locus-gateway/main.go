// Command locus-gateway is the TPT Locus API gateway (spec.txt §3 API Gateway,
// Phase 9). It exposes HTTP REST + WebSocket endpoints for submitting goals and
// streaming their status, translating those requests into gRPC calls against
// the Locus Rust core (locus-bus gRPC services).
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"locus-gateway/internal/core"
	"locus-gateway/internal/gateway"
)

func main() {
	var (
		addr       = flag.String("addr", envOr("LOCUS_GATEWAY_ADDR", ":8080"), "gateway listen address")
		coreAddr   = flag.String("core", envOr("LOCUS_CORE_ADDR", "127.0.0.1:50051"), "Locus core gRPC endpoint")
		adminToken = flag.String("admin-token", envOr("LOCUS_GATEWAY_ADMIN_TOKEN", ""), "bearer token granting operator scope")
		userToken  = flag.String("user-token", envOr("LOCUS_GATEWAY_USER_TOKEN", ""), "bearer token granting end-user scope")
		noAuth     = flag.Bool("no-auth", envBool("LOCUS_GATEWAY_NO_AUTH"), "disable auth (open gateway; local dev only)")
		poll       = flag.Duration("poll", 0, "status stream poll interval (default 500ms)")
	)
	flag.Parse()

	coreClient, err := core.Dial(*coreAddr)
	if err != nil {
		log.Fatalf("failed to connect to Locus core: %v", err)
	}
	defer coreClient.Close()

	cfg := gateway.Config{Addr: *addr, PollInterval: *poll}
	if !*noAuth {
		tokens := map[string]gateway.Role{}
		if *adminToken != "" {
			tokens[*adminToken] = gateway.RoleAdmin
		}
		if *userToken != "" {
			tokens[*userToken] = gateway.RoleUser
		}
		cfg.Auth = gateway.NewAuth(true, tokens)
	}

	gw := gateway.New(coreClient, cfg)
	log.Printf("locus-gateway listening on %s (core %s, auth %v)", *addr, *coreAddr, cfg.Auth != nil && cfg.Auth.Required)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := gw.Serve(); err != nil {
			log.Printf("gateway server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down locus-gateway")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string) bool {
	v := os.Getenv(key)
	return v == "1" || v == "true" || v == "yes"
}
