package spec

import (
	"strings"
	"testing"
)

func TestRegistryProxyPort(t *testing.T) {
	if RegistryProxyPort != 40999 || RegistryProxyPort >= ServiceBasePort {
		t.Fatalf("RegistryProxyPort = %d", RegistryProxyPort)
	}
	for _, access := range []struct {
		name     string
		registry *Registry
	}{
		{"set", &Registry{Access: &RegistryAccess{Read: []string{"team/app"}}}},
		{"empty lists", &Registry{Access: &RegistryAccess{Read: []string{}, Push: []string{}}}},
		{"absent", nil},
	} {
		for _, use := range []struct {
			name, at string
			ports    []Port
			servers  []Server
		}{
			{"network.ports", "network.ports[0]: 40999", []Port{{Port: 40999, Name: "p"}}, nil},
			{"server", "workload.servers[0].port: 40999", nil, []Server{{Name: "web", Port: 40999}}},
			{"next port", "", []Port{{Port: 40998, Name: "p"}, {Port: 41000, Name: "q"}}, []Server{{Name: "web", Port: 40998}, {Name: "api", Port: 41000}}},
		} {
			t.Run(access.name+"/"+use.name, func(t *testing.T) {
				sp := RunSpec{Image: Image{Ref: "alpine"}, Workload: Workload{Command: []string{"true"}, Servers: use.servers},
					Network: Network{Ports: use.ports}, Registry: access.registry}
				err := sp.Normalize(BuiltinDefaults)
				if access.registry == nil || use.at == "" {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), use.at+" is the registry proxy's port") {
					t.Fatalf("got %v", err)
				}
			})
		}
	}
}
