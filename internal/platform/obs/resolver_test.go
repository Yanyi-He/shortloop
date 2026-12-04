package obs

import (
	"context"
	"testing"

	"github.com/cloudwego/kitex/pkg/loadbalance"
	"github.com/cloudwego/kitex/pkg/loadbalance/lbcache"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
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

// Kitex shares a balancer per resolver name, so two targets must never share a name.
func TestResolverNameIsPerTarget(t *testing.T) {
	if newTCPResolver("video:8801").Name() == newTCPResolver("feed:8803").Name() {
		t.Fatal("resolvers for different targets share a name; Kitex would route both to one service")
	}
}

// Through Kitex's shared balancer cache (as clients use it), each target keeps its own address.
func TestBalancerCacheRoutesEachTargetToItsOwnAddress(t *testing.T) {
	ctx := context.Background()
	for _, addr := range []string{"video.invalid:8801", "feed.invalid:8803"} {
		f := lbcache.NewBalancerFactory(newTCPResolver(addr), loadbalance.NewWeightedBalancer(), lbcache.Options{Cacheable: true})
		b, err := f.Get(ctx, rpcinfo.NewEndpointInfo("svc", "m", nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		if got := b.GetPicker().Next(ctx, nil).Address().String(); got != addr {
			t.Fatalf("client for %s picked %s", addr, got)
		}
	}
}
