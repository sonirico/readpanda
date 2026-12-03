package rp

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/twmb/franz-go/pkg/kadm"
)

// TopicGroupLag pairs a consumer group with its total lag against one topic.
// It is the data structure powering the per-topic "consumers" view.
type TopicGroupLag struct {
	Group string
	Lag   int64
	Err   error
}

// GroupsForTopic lists every consumer group with committed offsets on the
// given topic, summed across partitions. Returned slice is sorted by lag
// descending (busiest groups first).
//
// kadm.Lag is not used here: it lists offsets for every topic any group
// touches and aborts on the first one the principal cannot describe. Only
// the requested topic's offsets are listed instead.
func (a *Admin) GroupsForTopic(ctx context.Context, topic string) ([]TopicGroupLag, error) {
	listed, err := a.cl.ListGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("kadm list groups: %w", err)
	}
	names := listed.Groups()
	if len(names) == 0 {
		return nil, nil
	}

	// Partial shard failures leave the failed groups out of the result,
	// matching what kadm.Lag does.
	var se *kadm.ShardErrors
	described, err := a.cl.DescribeGroups(ctx, names...)
	if err != nil && (!errors.As(err, &se) || se.AllFailed) {
		return nil, fmt.Errorf("kadm describe groups: %w", err)
	}
	fetched := a.cl.FetchManyOffsets(ctx, names...)
	starts, err := a.cl.ListStartOffsets(ctx, topic)
	if err != nil && !errors.As(err, &se) {
		return nil, fmt.Errorf("kadm list start offsets: %w", err)
	}
	ends, err := a.cl.ListEndOffsets(ctx, topic)
	if err != nil && !errors.As(err, &se) {
		return nil, fmt.Errorf("kadm list end offsets: %w", err)
	}

	var out []TopicGroupLag
	for _, g := range described.Sorted() {
		if g.Err != nil {
			out = append(out, TopicGroupLag{
				Group: g.Group,
				Err:   fmt.Errorf("describe group: %w", g.Err),
			})
			continue
		}
		f := fetched[g.Group]
		if f.Err != nil {
			out = append(out, TopicGroupLag{
				Group: g.Group,
				Err:   fmt.Errorf("fetch offsets: %w", f.Err),
			})
			continue
		}
		lag := kadm.CalculateGroupLagWithStartOffsets(g, f.Fetched, starts, ends)
		tl, ok := lag.TotalByTopic()[topic]
		if !ok {
			continue
		}
		out = append(out, TopicGroupLag{Group: g.Group, Lag: tl.Lag})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Lag > out[j].Lag })
	return out, nil
}

// TopicACL is one ACL entry on a topic resource.
type TopicACL struct {
	Principal  string
	Host       string
	Operation  string
	Permission string
	Pattern    string
}

// TopicACLs describes ACLs scoped to one topic. Empty slice + nil error means
// the broker returned no rules. Errors from the underlying DescribeACLs call
// are returned verbatim — Redpanda Cloud may not expose ACL APIs to every
// principal.
func (a *Admin) TopicACLs(ctx context.Context, topic string) ([]TopicACL, error) {
	b := kadm.NewACLs().
		Topics(topic).
		Operations().
		ResourcePatternType(kadm.ACLPatternAny).
		Allow().AllowHosts().
		Deny().DenyHosts()
	results, err := a.cl.DescribeACLs(ctx, b)
	if err != nil {
		return nil, fmt.Errorf("kadm describe acls: %w", err)
	}
	var out []TopicACL
	for _, r := range results {
		if r.Err != nil {
			return nil, fmt.Errorf("acl filter: %w", r.Err)
		}
		for _, d := range r.Described {
			out = append(out, TopicACL{
				Principal:  d.Principal,
				Host:       d.Host,
				Operation:  d.Operation.String(),
				Permission: d.Permission.String(),
				Pattern:    d.Pattern.String(),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Principal != out[j].Principal {
			return out[i].Principal < out[j].Principal
		}
		return out[i].Operation < out[j].Operation
	})
	return out, nil
}
