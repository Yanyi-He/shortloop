package obs

import (
	"context"
	"testing"
)

// A host that does not resolve yet must still be dialled over TCP, not as a Unix socket.
func TestResolverKeepsUnresolvedHostsOnTCP(t *testing.T) {
	r := newTCPResolver("not-yet-in-dns.invalid:8801, other.invalid:8802")
	res, err := r.Resolve(context.Background(), r.Target(context.Background(), nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Instances) != 2 {
		t.Fatalf("%d instances, want 2", len(res.Instances))
	}
	for _, in := range res.Instances {
		if in.Address().Network() != "tcp" {
			t.Fatalf("%s resolved as %s, want tcp", in.Address(), in.Address().Network())
		}
	}
	if got := res.Instances[0].Address().String(); got != "not-yet-in-dns.invalid:8801" {
		t.Fatalf("address %q", got)
	}
}
