/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package kubernetes

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/apache/kvrocks-controller/store/engine"
)

var _ engine.Engine = (*Kubernetes)(nil)

var fastTimings = Config{
	LeaseDuration: 3 * time.Second,
	RenewDeadline: 2 * time.Second,
	RetryPeriod:   500 * time.Millisecond,
}

type electOpt func(*Kubernetes)

func withoutRelease(k *Kubernetes) { k.releaseOnCancel = false }

// startElectEngine starts an engine (with leader election) and a consumer that
// counts LeaderChange notifications.
func startElectEngine(t *testing.T, client kubernetes.Interface, id string, timings Config, opts ...electOpt) (*Kubernetes, *atomic.Int64) {
	t.Helper()
	c := timings
	c.Namespace = testNamespace
	c.LeaseName = "elect-test"
	cfg, err := normalizeConfig(&c)
	require.NoError(t, err)

	k := newWithClient(id, cfg, client)
	for _, opt := range opts {
		opt(k)
	}
	k.start()
	t.Cleanup(func() { _ = k.Close() })

	var changes atomic.Int64
	go func() {
		for {
			select {
			case <-k.LeaderChange():
				changes.Add(1)
			case <-k.quitCh:
				return
			}
		}
	}()
	return k, &changes
}
func TestElectSingleLeader(t *testing.T) {
	k, _ := startElectEngine(t, fake.NewSimpleClientset(), "node0", Config{})

	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.True(t, k.IsReady(ctx))
	require.Equal(t, "node0", k.ID())
}
func TestElectFollowerSeesLeader(t *testing.T) {
	client := fake.NewSimpleClientset()
	node0, _ := startElectEngine(t, client, "node0", fastTimings)
	require.Eventually(t, func() bool { return node0.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	node1, _ := startElectEngine(t, client, "node1", fastTimings)
	require.Eventually(t, func() bool { return node1.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.True(t, node1.IsReady(ctx))

	// The follower must not steal a lease that is being renewed.
	require.Never(t, func() bool { return node1.Leader() != "node0" }, 2*fastTimings.LeaseDuration, 100*time.Millisecond)
}
func TestElectLeaderChangeNotified(t *testing.T) {
	client := fake.NewSimpleClientset()
	node0, changes0 := startElectEngine(t, client, "node0", fastTimings)
	require.Eventually(t, func() bool { return changes0.Load() > 0 && node0.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	node1, changes1 := startElectEngine(t, client, "node1", fastTimings)
	require.Eventually(t, func() bool { return changes1.Load() > 0 && node1.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	before := changes1.Load()
	require.NoError(t, node0.Close())
	require.Eventually(t, func() bool { return changes1.Load() > before && node1.Leader() == "node1" }, 5*time.Second, 50*time.Millisecond)
}

// Nobody reading LeaderChange must not stop lease renewal.
func TestElectSlowConsumer(t *testing.T) {
	client := fake.NewSimpleClientset()
	c := fastTimings
	c.Namespace, c.LeaseName = testNamespace, "slow"
	cfg, err := normalizeConfig(&c)
	require.NoError(t, err)
	k := newWithClient("node0", cfg, client)
	k.start() // no consumer on purpose
	defer func() { require.NoError(t, k.Close()) }()

	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	renewTime := func() time.Time {
		l, err := client.CoordinationV1().Leases(testNamespace).Get(context.Background(), "slow", metav1.GetOptions{})
		require.NoError(t, err)
		return l.Spec.RenewTime.Time
	}
	first := renewTime()
	require.Eventually(t, func() bool { return renewTime().After(first) }, 3*fastTimings.RetryPeriod+time.Second, 100*time.Millisecond)
	require.Equal(t, "node0", k.Leader())
}
func TestElectClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	client := fake.NewSimpleClientset()
	c := Config{Namespace: testNamespace, LeaseName: "close"}
	cfg, err := normalizeConfig(&c)
	require.NoError(t, err)
	k := newWithClient("node0", cfg, client)
	k.start()
	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	start := time.Now()
	require.NoError(t, k.Close())
	require.Less(t, time.Since(start), cfg.RenewDeadline)
	require.NoError(t, k.Close(), "Close must be idempotent")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.False(t, k.IsReady(ctx))
	ok := assertEventuallyGoroutines(t, baseline)
	require.True(t, ok, "background goroutines must exit")
}
func TestFailoverOnClose(t *testing.T) {
	client := fake.NewSimpleClientset()
	node0, _ := startElectEngine(t, client, "node0", Config{})
	require.Eventually(t, func() bool { return node0.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	node1, _ := startElectEngine(t, client, "node1", Config{})
	require.Eventually(t, func() bool { return node1.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, node0.Close())
	require.Eventually(t, func() bool { return node1.Leader() == "node1" }, 5*time.Second, 50*time.Millisecond)
}
func TestFailoverWithoutRelease(t *testing.T) {
	client := fake.NewSimpleClientset()
	node0, _ := startElectEngine(t, client, "node0", fastTimings, withoutRelease)
	require.Eventually(t, func() bool { return node0.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	node1, _ := startElectEngine(t, client, "node1", fastTimings)
	require.Eventually(t, func() bool { return node1.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	stopped := time.Now()
	require.NoError(t, node0.Close()) // stops renewing, keeps the lease

	// Without a release the follower has to wait for the lease to expire.
	require.Never(t, func() bool { return node1.Leader() == "node1" }, fastTimings.LeaseDuration/2, 50*time.Millisecond)
	bound := fastTimings.LeaseDuration + fastTimings.RetryPeriod + 2*time.Second
	require.Eventually(t, func() bool { return node1.Leader() == "node1" }, bound-time.Since(stopped), 50*time.Millisecond)
}

func assertEventuallyGoroutines(t *testing.T, baseline int) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	t.Logf("baseline=%d now=%d\n%s", baseline, runtime.NumGoroutine(), buf[:runtime.Stack(buf, true)])
	return false
}

// A node that can still read the Lease but can no longer renew it must not keep
// reporting itself as leader just because the stale Lease names it.
func TestElectLostRenewalIsNotLeader(t *testing.T) {
	client := fake.NewSimpleClientset()
	// Reactors must be installed before the client is used concurrently.
	var forbid atomic.Bool
	client.PrependReactor("update", "leases", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		if forbid.Load() {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, "elect-test", errors.New("rbac"))
		}
		return false, nil, nil
	})
	k, _ := startElectEngine(t, client, "node0", fastTimings)
	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	forbid.Store(true)

	// Leadership ends after renew_deadline; from then on the node must not
	// claim it, even though the Lease still names it.
	require.Eventually(t, func() bool { return k.Leader() != "node0" }, fastTimings.RenewDeadline+2*time.Second, 50*time.Millisecond)
	require.Never(t, func() bool { return k.Leader() == "node0" }, 2*fastTimings.LeaseDuration, 50*time.Millisecond)

	// Once renewals work again it takes the lease back.
	forbid.Store(false)
	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
}
