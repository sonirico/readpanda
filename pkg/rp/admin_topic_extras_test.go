package rp

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

const (
	testMineTopic   = "mine"
	testSecretTopic = "secret"
	testMineGroup   = "g-mine"
	testSecretGroup = "g-secret"
	testViewerUser  = "viewer"
	testViewerPass  = "viewer-pass"
)

// newTestACLCluster starts a kfake cluster where the viewer may describe
// every group but only the "mine" topic. Each topic holds three records and
// has one group committed at offset 1, so each group lags by 2.
func newTestACLCluster(t *testing.T) *kfake.Cluster {
	t.Helper()
	allow := func(res kmsg.ACLResourceType, name string, op kmsg.ACLOperation) kfake.ACL {
		return kfake.ACL{Resource: res, Name: name, Operation: op, Allow: true}
	}
	c, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(1, testMineTopic, testSecretTopic),
		kfake.EnableSASL(),
		kfake.EnableACLs(),
		kfake.Superuser("SCRAM-SHA-256", "admin", "admin"),
		kfake.User("SCRAM-SHA-256", testViewerUser, testViewerPass,
			allow(kmsg.ACLResourceTypeCluster, "kafka-cluster", kmsg.ACLOperationDescribe),
			allow(kmsg.ACLResourceTypeGroup, "*", kmsg.ACLOperationDescribe),
			allow(kmsg.ACLResourceTypeTopic, testMineTopic, kmsg.ACLOperationDescribe),
		),
	)
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(c.Close)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.SASL(scram.Auth{User: "admin", Pass: "admin"}.AsSha256Mechanism()),
	)
	if err != nil {
		t.Fatalf("admin client: %v", err)
	}
	t.Cleanup(cl.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, topic := range []string{testMineTopic, testSecretTopic} {
		for range 3 {
			rec := &kgo.Record{Topic: topic, Value: []byte("x")}
			if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
				t.Fatalf("produce %s: %v", topic, err)
			}
		}
	}
	adm := kadm.NewClient(cl)
	for group, topic := range map[string]string{
		testMineGroup:   testMineTopic,
		testSecretGroup: testSecretTopic,
	} {
		var offsets kadm.Offsets
		offsets.AddOffset(topic, 0, 1, -1)
		if err := adm.CommitAllOffsets(ctx, group, offsets); err != nil {
			t.Fatalf("commit %s: %v", group, err)
		}
	}

	// A live member assigned to the secret topic: its assignment is what
	// makes kadm.Lag list offsets for a topic the viewer cannot describe.
	assigned := make(chan struct{})
	member, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.SASL(scram.Auth{User: "admin", Pass: "admin"}.AsSha256Mechanism()),
		kgo.ConsumerGroup(testSecretGroup),
		kgo.ConsumeTopics(testSecretTopic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			close(assigned)
		}),
	)
	if err != nil {
		t.Fatalf("member client: %v", err)
	}
	t.Cleanup(member.Close)
	go member.PollFetches(ctx)
	select {
	case <-assigned:
	case <-ctx.Done():
		t.Fatalf("member never assigned: %v", ctx.Err())
	}
	return c
}

func TestGroupsForTopic(t *testing.T) {
	t.Run("ignores groups on topics the principal cannot describe", func(t *testing.T) {
		// Arrange
		c := newTestACLCluster(t)
		admin, err := NewAdmin(AdminConfig{
			Brokers:  c.ListenAddrs(),
			SASLUser: testViewerUser,
			SASLPass: testViewerPass,
		})
		if err != nil {
			t.Fatalf("NewAdmin: %v", err)
		}
		t.Cleanup(admin.Close)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Act
		got, err := admin.GroupsForTopic(ctx, testMineTopic)

		// Assert
		if err != nil {
			t.Fatalf("GroupsForTopic: %v", err)
		}
		want := []TopicGroupLag{{Group: testMineGroup, Lag: 2}}
		if len(got) != len(want) || got[0] != want[0] {
			t.Fatalf("GroupsForTopic = %+v, want %+v", got, want)
		}
	})
}
