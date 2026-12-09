/*
Copyright (c) 2026 Diagrid Inc.
Licensed under the MIT License.
*/

package suite

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dapr/kit/ptr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"

	"github.com/diagridio/go-etcd-cron/api"
	"github.com/diagridio/go-etcd-cron/tests/framework/cron/integration"
	"github.com/diagridio/go-etcd-cron/tests/framework/etcd"
)

// A triggered job whose delete cannot commit must not block shutdown, and is
// triggered again by the next cron instead of being lost.
func Test_deleteshutdown(t *testing.T) {
	t.Parallel()

	const jobKey = "abc/jobs/def"

	var deleting atomic.Int64

	// Deletes of the job never commit on this client, as without etcd quorum.
	block := grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if txn, ok := req.(*etcdserverpb.TxnRequest); ok {
			for _, op := range txn.GetSuccess() {
				if del := op.GetRequestDeleteRange(); del != nil && string(del.GetKey()) == jobKey {
					deleting.Add(1)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})

	endpoint := etcd.EmbeddedServer(t)

	cron1 := integration.New(t, integration.Options{
		Instances: 1,
		Client:    etcd.BareClient(t, endpoint, block),
	})

	require.NoError(t, cron1.API().Add(cron1.Context(), "def", &api.Job{
		DueTime: ptr.Of("0s"),
	}))

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, 1, cron1.Triggered())
		assert.Positive(c, deleting.Load())
	}, 10*time.Second, 10*time.Millisecond)

	// Fails the test if the cron does not stop.
	cron1.Close()

	client := etcd.BareClient(t, endpoint)
	resp, err := client.Get(t.Context(), jobKey)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "the job must survive its abandoned delete")

	cron2 := integration.New(t, integration.Options{
		Instances: 1,
		Client:    etcd.BareClient(t, endpoint),
	})

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, 1, cron2.Triggered())
		resp, err := client.Get(t.Context(), jobKey)
		require.NoError(c, err)
		assert.Empty(c, resp.Kvs)
	}, 10*time.Second, 10*time.Millisecond)
}
