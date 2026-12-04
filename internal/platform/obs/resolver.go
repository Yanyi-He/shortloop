package obs

import (
	"context"
	"strings"

	"github.com/cloudwego/kitex/pkg/discovery"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
)

// tcpResolver is a static resolver whose instances are always TCP.
//
// client.WithHostPorts resolves each host once, when the client is built, and if that DNS
// lookup fails it silently treats "video:8801" as a Unix socket path for the life of the
// process. On a cold start (CI, a fresh compose stack, a pod scheduled before its peer's DNS
// record exists) every call then fails with "dial unix video:8801". Here the host name is
// kept as is and resolved at dial time, so the client recovers once DNS is ready and follows
// a peer whose IP changes after a restart.
type tcpResolver struct {
	desc      string
	instances []discovery.Instance
}

func newTCPResolver(hostPorts string) *tcpResolver {
	r := &tcpResolver{desc: hostPorts}
	for _, hp := range strings.Split(hostPorts, ",") {
		if hp = strings.TrimSpace(hp); hp != "" {
			r.instances = append(r.instances, discovery.NewInstance("tcp", hp, discovery.DefaultWeight, nil))
		}
	}
	if len(r.instances) == 0 {
		panic("obs: no RPC address configured")
	}
	return r
}

func (r *tcpResolver) Target(context.Context, rpcinfo.EndpointInfo) string { return r.desc }

func (r *tcpResolver) Resolve(context.Context, string) (discovery.Result, error) {
	return discovery.Result{Cacheable: true, CacheKey: r.desc, Instances: r.instances}, nil
}

func (r *tcpResolver) Diff(key string, prev, next discovery.Result) (discovery.Change, bool) {
	return discovery.DefaultDiff(key, prev, next)
}

// Name must be unique per target: Kitex caches one balancer factory per resolver name and
// reuses its resolver for every client with that name, so a shared name would route every
// client to the first target registered (WithHostPorts names its resolver after its targets
// for the same reason).
func (r *tcpResolver) Name() string { return "static-tcp:" + r.desc }
