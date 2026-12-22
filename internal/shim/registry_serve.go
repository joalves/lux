package shim

import (
	"errors"

	"github.com/marcioapm/lux/internal/proto"
)

// startRegistry serves the registry proxy, if the Run has one, to the
// workload user.
func (s *Shim) startRegistry() error {
	if s.registry == nil {
		return nil
	}
	return s.registry.listen(s.registryAddr, s.registrySocket, s.user.uid, s.user.gid)
}

// registryRefused records that the registry refused the scope's token. In
// a goroutine: a request calls it, and the output may be blocked on disk.
func (s *Shim) registryRefused(revision int) {
	go s.out.Event(proto.EvRegistry, map[string]any{"phase": "refused", "revision": revision})
}

// setRegistryScope puts the runner's scope in force. On an error, which
// quotes no string of the scope, the one before it stays.
func (s *Shim) setRegistryScope(r *proto.RegistryScope) error {
	switch {
	case s.registry == nil:
		return errors.New("this Run has no registry proxy")
	case r == nil:
		return errors.New("registry message without a scope")
	}
	return s.registry.setScope(registryScope{
		revision: r.Revision, host: r.Host, repoPrefix: r.RepoPrefix, region: r.Region,
		read: r.Read, push: r.Push, token: r.Token, expiresAt: r.ExpiresAt,
	})
}
