package egress

import (
	"context"
	"net/netip"
	"testing"

	"github.com/marcioapm/lux/internal/spec"
	"golang.org/x/net/dns/dnsmessage"
)

// Apply's https hosts are open to a restricted Run on TCP port 443 and
// nothing else, by exactly those names; a rule of the Run's own for the
// same name keeps every port; another Run gets nothing from them.
func TestHTTPSHosts(t *testing.T) {
	const reg, layers, other = "registry.example.com", "layers.example.com", "other.example.com"
	addrs := map[string]string{reg: "203.0.113.1", layers: "203.0.113.2", other: "203.0.113.3"}
	k, f := lookupFirewall(t, func(_ context.Context, h string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr(addrs[h])}, nil
	})
	apply := func(iface, gateway string, rules []spec.EgressRule, https ...string) {
		t.Helper()
		if err := f.Apply(context.Background(), iface, netip.MustParseAddr(gateway), false, rules, nil, https...); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Remove(iface) })
	}
	apply("lux1", "127.0.1.1", []spec.EgressRule{{Host: other}}, reg, layers)
	apply("lux2", "127.0.1.2", []spec.EgressRule{{Host: "*.example.com"}}, reg)
	apply("lux3", "127.0.1.3", nil)
	if rc, _ := ask(t, f, "lux2", reg); rc != dnsmessage.RCodeSuccess {
		t.Fatalf("lux2's %s: %v", reg, rc)
	}
	for _, c := range []struct {
		iface, host string
		port        int
		want        string
	}{
		{"lux1", reg, 443, "accept"}, {"lux1", layers, 443, "accept"},
		{"lux1", reg, 80, "drop"}, {"lux1", layers, 22, "drop"},
		{"lux1", other, 443, "accept"}, {"lux1", other, 80, "accept"},
		{"lux2", reg, 443, "accept"}, {"lux2", reg, 80, "accept"},
		{"lux3", reg, 443, "drop"}, {"lux3", layers, 443, "drop"},
	} {
		if got := k.send(tcpTo(c.iface, addrs[c.host], c.port), true); got != c.want {
			t.Errorf("%s to %s:%d: %s, want %s", c.iface, c.host, c.port, got, c.want)
		}
	}
	udp := tcpTo("lux1", addrs[reg], 443)
	udp.proto = "udp"
	if got := k.send(udp, true); got != "drop" {
		t.Errorf("UDP 443: %s", got)
	}
	for name, want := range map[string]dnsmessage.RCode{reg: dnsmessage.RCodeSuccess, layers: dnsmessage.RCodeSuccess, "x." + reg: dnsmessage.RCodeRefused} {
		rc, got := ask(t, f, "lux1", name)
		if rc != want || (want == dnsmessage.RCodeSuccess) != (len(got) == 1) {
			t.Errorf("lookup of %s: %v %v", name, rc, got)
		}
		if rc, _ := askType(t, f, "lux1", name, dnsmessage.TypeAAAA); rc != want {
			t.Errorf("AAAA lookup of %s: %v", name, rc)
		}
	}
	if rc, _ := ask(t, f, "lux3", reg); rc != dnsmessage.RCodeRefused {
		t.Errorf("lux3's lookup of %s: %v", reg, rc)
	}
	// A Run applied once the name is resolved gets the addresses known.
	apply("lux4", "127.0.1.4", nil, layers)
	if got := k.send(tcpTo("lux4", addrs[layers], 443), true); got != "accept" {
		t.Errorf("lux4 to an address resolved before it: %s", got)
	}
	// New addresses reach both sets, and removal leaves nothing behind.
	addrs[reg], addrs[layers] = "203.0.113.9", "203.0.113.10"
	f.refresh(context.Background())
	for _, iface := range []string{"lux1", "lux4"} {
		if got := k.send(tcpTo(iface, addrs[layers], 443), true); got != "accept" {
			t.Errorf("%s to the layer host's new address: %s", iface, got)
		}
	}
	if a, b := k.send(tcpTo("lux1", addrs[reg], 443), true), k.send(tcpTo("lux1", addrs[reg], 80), true); a != "accept" || b != "drop" {
		t.Errorf("a new address: 443 %s, 80 %s", a, b)
	}
	f.Remove("lux1")
	f.Remove("lux4")
	if k.st.sets[httpsName("lux1")] != nil || f.resolved[layers] != nil {
		t.Error("lux1's https set or names outlive it")
	}
	if k.st.sets[httpsName("lux3")] != nil {
		t.Error("an https set without https hosts")
	}
}
