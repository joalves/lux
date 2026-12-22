package proto

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestShimConfigRegistryProxyJSON(t *testing.T) {
	for _, on := range []bool{true, false} {
		in := ShimConfig{RunID: "r1", Epoch: 2, Adapter: "generic", Command: []string{"true"}, RegistryProxy: on}
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), `"registryProxy":true`) != on || strings.Contains(string(b), "registryProxy") != on {
			t.Errorf("%v: %s", on, b)
		}
		var out ShimConfig
		if err := json.Unmarshal(b, &out); err != nil || !reflect.DeepEqual(in, out) {
			t.Errorf("round trip: %v %+v", err, out)
		}
	}
}
