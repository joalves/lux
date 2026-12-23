package server

import (
	"context"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/proto"
)

func TestRegistryScopeNeverQueued(t *testing.T) {
	const token = "live-token-value"
	// A nil transaction: a refusal after the first query would panic.
	_, err := enqueueID(context.Background(), nil, "h1", "r1", 1, proto.MsgRegistryScope, proto.RegistryScope{Token: token})
	if err == nil || !strings.Contains(err.Error(), proto.MsgRegistryScope) || strings.Contains(err.Error(), token) {
		t.Fatalf("got %v", err)
	}
}
