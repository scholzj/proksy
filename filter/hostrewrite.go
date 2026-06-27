package filter

import (
	"github.com/scholzj/go-kafka-protocol/api/describecluster"
	"github.com/scholzj/go-kafka-protocol/api/fetch"
	"github.com/scholzj/go-kafka-protocol/api/findcoordinator"
	"github.com/scholzj/go-kafka-protocol/api/metadata"
	"github.com/scholzj/go-kafka-protocol/api/produce"
	"github.com/scholzj/go-kafka-protocol/api/shareacknowledge"
	"github.com/scholzj/go-kafka-protocol/api/sharefetch"
	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/proksy"
)

// Resolver maps a Kafka node ID to the host and port that should be advertised to clients in its
// place. It returns ok=false when there is no mapping for the node, in which case that node's
// address is left unchanged.
type Resolver func(nodeID int32) (host string, port int32, ok bool)

// describeClusterBrokerEndpointType is the DescribeClusterResponse.EndpointType value (1=brokers)
// for which broker addresses should be rewritten; controller endpoints (2) are left alone.
const describeClusterBrokerEndpointType int8 = 1

// HostRewriteFilter rewrites the broker host/port that a cluster advertises to clients so that
// clients are directed back through the proxy rather than to the real brokers. It covers every
// response that carries broker addresses: Metadata, FindCoordinator, DescribeCluster, and the
// NodeEndpoints leader hints in Produce, Fetch, ShareFetch, and ShareAcknowledge.
//
// This is the generalised form of the rewriting that Kekspose does inline; a Kekspose-style use
// supplies a resolver that maps each node ID to localhost and its forwarded port.
type HostRewriteFilter struct {
	resolve Resolver
}

// HostRewrite builds a filter that rewrites advertised broker addresses using resolve. It panics if
// resolve is nil, since a nil resolver would otherwise panic only later, on the first response that
// carries a broker address, tearing that connection down via the engine's panic recovery.
func HostRewrite(resolve Resolver) *HostRewriteFilter {
	if resolve == nil {
		panic("filter: HostRewrite requires a non-nil Resolver")
	}
	return &HostRewriteFilter{resolve: resolve}
}

// InterestedAPIKeys implements proksy.APIKeyInterest, limiting the filter (and its decoding cost) to
// the responses that actually carry broker addresses.
func (f *HostRewriteFilter) InterestedAPIKeys() []int16 {
	return []int16{
		messages.Produce,
		messages.Fetch,
		messages.Metadata,
		messages.FindCoordinator,
		messages.DescribeCluster,
		messages.ShareFetch,
		messages.ShareAcknowledge,
	}
}

// OnResponse implements proksy.ResponseFilter.
func (f *HostRewriteFilter) OnResponse(ctx *proksy.Context, msg *proksy.ResponseMessage) (proksy.Action, error) {
	body, err := msg.Decode()
	if err != nil {
		// Fail open: a body we cannot decode (e.g. a newer version) is forwarded untouched rather
		// than breaking the connection.
		ctx.Logger.Warn("hostrewrite: forwarding response undecoded",
			"api", messages.Name(msg.APIKey()), "apiVersion", msg.APIVersion(), "error", err)
		return proksy.Pass, nil
	}

	changed := false
	switch r := body.(type) {
	case *metadata.MetadataResponse:
		if r.Brokers != nil {
			brokers := *r.Brokers
			changed = f.rewriteEach(ctx, len(brokers),
				func(i int) int32 { return brokers[i].NodeId },
				func(i int, host *string, port int32) { brokers[i].Host, brokers[i].Port = host, port })
		}
	case *produce.ProduceResponse:
		if r.NodeEndpoints != nil {
			eps := *r.NodeEndpoints
			changed = f.rewriteEach(ctx, len(eps),
				func(i int) int32 { return eps[i].NodeId },
				func(i int, host *string, port int32) { eps[i].Host, eps[i].Port = host, port })
		}
	case *fetch.FetchResponse:
		if r.NodeEndpoints != nil {
			eps := *r.NodeEndpoints
			changed = f.rewriteEach(ctx, len(eps),
				func(i int) int32 { return eps[i].NodeId },
				func(i int, host *string, port int32) { eps[i].Host, eps[i].Port = host, port })
		}
	case *sharefetch.ShareFetchResponse:
		if r.NodeEndpoints != nil {
			eps := *r.NodeEndpoints
			changed = f.rewriteEach(ctx, len(eps),
				func(i int) int32 { return eps[i].NodeId },
				func(i int, host *string, port int32) { eps[i].Host, eps[i].Port = host, port })
		}
	case *shareacknowledge.ShareAcknowledgeResponse:
		if r.NodeEndpoints != nil {
			eps := *r.NodeEndpoints
			changed = f.rewriteEach(ctx, len(eps),
				func(i int) int32 { return eps[i].NodeId },
				func(i int, host *string, port int32) { eps[i].Host, eps[i].Port = host, port })
		}
	case *describecluster.DescribeClusterResponse:
		if r.EndpointType == describeClusterBrokerEndpointType && r.Brokers != nil {
			brokers := *r.Brokers
			changed = f.rewriteEach(ctx, len(brokers),
				func(i int) int32 { return brokers[i].BrokerId },
				func(i int, host *string, port int32) { brokers[i].Host, brokers[i].Port = host, port })
		}
	case *findcoordinator.FindCoordinatorResponse:
		changed = f.rewriteFindCoordinator(ctx, r)
	}

	if changed {
		msg.SetModified()
	}
	return proksy.Pass, nil
}

// rewriteFindCoordinator handles both the pre-v4 single-coordinator shape (Host/NodeId/Port on the
// response itself) and the v4+ Coordinators array.
func (f *HostRewriteFilter) rewriteFindCoordinator(ctx *proksy.Context, r *findcoordinator.FindCoordinatorResponse) bool {
	if r.Host != nil {
		if r.NodeId < 0 {
			return false
		}
		host, port, ok := f.resolve(r.NodeId)
		if !ok {
			f.warnUnmapped(ctx, r.NodeId)
			return false
		}
		r.Host, r.Port = &host, port
		return true
	}
	if r.Coordinators != nil {
		coords := *r.Coordinators
		return f.rewriteEach(ctx, len(coords),
			func(i int) int32 { return coords[i].NodeId },
			func(i int, host *string, port int32) { coords[i].Host, coords[i].Port = host, port })
	}
	return false
}

// rewriteEach applies the resolver to every endpoint in a list, skipping sentinel (negative) node
// IDs and unmapped nodes. It returns whether anything was changed.
func (f *HostRewriteFilter) rewriteEach(ctx *proksy.Context, count int, nodeID func(int) int32, set func(i int, host *string, port int32)) bool {
	changed := false
	for i := 0; i < count; i++ {
		id := nodeID(i)
		if id < 0 {
			continue
		}
		host, port, ok := f.resolve(id)
		if !ok {
			f.warnUnmapped(ctx, id)
			continue
		}
		h := host
		set(i, &h, port)
		changed = true
	}
	return changed
}

func (f *HostRewriteFilter) warnUnmapped(ctx *proksy.Context, nodeID int32) {
	ctx.Logger.Warn("hostrewrite: no mapping for node, leaving advertised address unchanged", "nodeId", nodeID)
}
