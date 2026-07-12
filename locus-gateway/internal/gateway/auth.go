package gateway

import (
	"context"
	"net/http"
	"strings"
)

// Role is the authorization scope of a gateway API key.
type Role string

const (
	// RoleUser may submit goals and read status (end-user scope).
	RoleUser Role = "user"
	// RoleAdmin may additionally register agents and drive their lifecycle
	// (operator scope).
	RoleAdmin Role = "admin"
)

// AuthConfig holds the gateway's API-key based AuthN/AuthZ policy. It is a
// lightweight bearer-token scheme suitable for a single-tenant deployment
// fronting the local Locus core; swap for a real IdP/OIDC verifier in
// multi-tenant settings.
type AuthConfig struct {
	// Required gates every endpoint on a valid bearer token. When false the
	// gateway runs open (useful for local dev / hermetic tests).
	Required bool
	// tokens maps a bearer token to the role it grants.
	tokens map[string]Role
}

// NewAuth builds an auth config from a token→role map.
func NewAuth(required bool, tokens map[string]Role) *AuthConfig {
	if tokens == nil {
		tokens = map[string]Role{}
	}
	return &AuthConfig{Required: required, tokens: tokens}
}

// roleOf resolves a bearer token to its role. The second return is false when
// the token is unknown.
func (a *AuthConfig) roleOf(token string) (Role, bool) {
	r, ok := a.tokens[token]
	return r, ok
}

func atLeast(have, want Role) bool {
	if want == RoleUser {
		return true // any authenticated caller satisfies a user requirement
	}
	return have == RoleAdmin
}

// Require wraps a handler so that, when auth is enabled, the request must
// carry a valid bearer token granting at least `role`. The granted role is
// stored on the request context.
func (a *AuthConfig) Require(role Role, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !a.Required {
			ctx := context.WithValue(r.Context(), roleCtxKey, RoleAdmin)
			h(w, r.WithContext(ctx))
			return
		}
		tok, ok := bearerToken(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "missing or malformed Authorization bearer token")
			return
		}
		got, known := a.roleOf(tok)
		if !known {
			writeError(w, http.StatusUnauthorized, "invalid API token")
			return
		}
		if !atLeast(got, role) {
			writeError(w, http.StatusForbidden, "token lacks required scope")
			return
		}
		ctx := context.WithValue(r.Context(), roleCtxKey, got)
		h(w, r.WithContext(ctx))
	}
}

func bearerToken(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(h, prefix) {
		return "", false
	}
	tok := strings.TrimSpace(strings.TrimPrefix(h, prefix))
	if tok == "" {
		return "", false
	}
	return tok, true
}

type ctxKey int

const roleCtxKey ctxKey = iota

// roleFrom extracts the caller's role from the request context (RoleUser when
// unset, which is safe because handlers only call this behind Require).
func roleFrom(r *http.Request) Role {
	if v, ok := r.Context().Value(roleCtxKey).(Role); ok {
		return v
	}
	return RoleUser
}
