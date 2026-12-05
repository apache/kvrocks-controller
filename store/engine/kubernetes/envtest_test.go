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
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/apache/kvrocks-controller/consts"
	"github.com/apache/kvrocks-controller/store/engine"
)

// Integration tests against a real kube-apiserver and etcd started by envtest.
// They run only when KUBEBUILDER_ASSETS points at the envtest binaries, e.g.
//
//	KUBEBUILDER_ASSETS=$(setup-envtest use 1.32.x -p path) go test ./store/engine/kubernetes/
var (
	testEnv   *envtest.Environment
	nsCounter atomic.Int64
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	testEnv = &envtest.Environment{}
	if _, err := testEnv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to start envtest: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := testEnv.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to stop envtest: %v\n", err)
	}
	os.Exit(code)
}

// envtestAdmin returns an admin client and a fresh namespace.
func envtestAdmin(t *testing.T) (kubernetes.Interface, string) {
	t.Helper()
	if testEnv == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; skipping envtest integration test")
	}
	client, err := kubernetes.NewForConfig(testEnv.Config)
	require.NoError(t, err)
	ns := fmt.Sprintf("kvctl-%d-%d", time.Now().UnixNano()%1e9, nsCounter.Add(1))
	_, err = client.CoreV1().Namespaces().Create(context.Background(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	return client, ns
}

func envtestEngine(t *testing.T, client kubernetes.Interface, ns, id, leaseName string, timings Config, elect bool) *Kubernetes {
	t.Helper()
	c := timings
	c.Namespace, c.LeaseName = ns, leaseName
	cfg, err := normalizeConfig(&c)
	require.NoError(t, err)
	k := newWithClient(id, cfg, client)
	if elect {
		k.start()
		go func() {
			for {
				select {
				case <-k.LeaderChange():
				case <-k.quitCh:
					return
				}
			}
		}()
	}
	t.Cleanup(func() { _ = k.Close() })
	return k
}

// KV operations against a real API server.
func TestEnvtestKV(t *testing.T) {
	client, ns := envtestAdmin(t)
	ctx := context.Background()
	a := envtestEngine(t, client, ns, "a", "store-a", Config{}, false)
	b := envtestEngine(t, client, ns, "b", "store-b", Config{}, false)

	_, err := a.Get(ctx, "/a/b/c0")
	require.ErrorIs(t, err, consts.ErrNotFound)

	for _, k := range []string{"/a/b", "/a/b/c0", "/a/b/c1", "/a/b/c0/deep", "/a/bc/x"} {
		require.NoError(t, a.Set(ctx, k, []byte("v:"+k)))
	}
	require.NoError(t, a.Set(ctx, "/a/b/c1", []byte("v2")))
	require.NoError(t, b.Set(ctx, "/a/b/c0", []byte("from-b")))

	got, err := a.Get(ctx, "/a/b/c1")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)

	entries, err := a.List(ctx, "/a/b/")
	require.NoError(t, err)
	require.Equal(t, []engine.Entry{
		{Key: "c0", Value: []byte("v:/a/b/c0")},
		{Key: "c1", Value: []byte("v2")},
	}, entries)
	entries, err = b.List(ctx, "/a/b")
	require.NoError(t, err)
	require.Equal(t, []engine.Entry{{Key: "c0", Value: []byte("from-b")}}, entries)

	s, err := client.CoreV1().Secrets(ns).Get(ctx, secretName("store-a", "/a/b/c0"), metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, corev1.SecretType(secretType), s.Type)
	require.Equal(t, "/a/b/c0", s.Annotations[annotationKey])

	require.NoError(t, a.Delete(ctx, "/a/b/c0"))
	require.NoError(t, a.Delete(ctx, "/a/b/c0"))
	ok, err := a.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = b.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.True(t, ok)
}

// The value size bound, and confirmation that MaxValueSize is exactly the API
// server's own Secret limit.
func TestEnvtestValueSize(t *testing.T) {
	client, ns := envtestAdmin(t)
	ctx := context.Background()
	e := envtestEngine(t, client, ns, "a", "store-a", Config{}, false)

	for _, size := range []int{MaxValueSize - 1, MaxValueSize} {
		key := fmt.Sprintf("/size/%d", size)
		require.NoError(t, e.Set(ctx, key, bytes.Repeat([]byte("x"), size)))
		got, err := e.Get(ctx, key)
		require.NoError(t, err)
		require.Len(t, got, size)
	}
	require.ErrorIs(t, e.Set(ctx, "/size/over", bytes.Repeat([]byte("x"), MaxValueSize+1)), ErrValueTooLarge)

	// Bypassing the engine check, the API server must reject one byte more.
	over := e.newSecret("kvctl-over", "/size/raw", bytes.Repeat([]byte("x"), MaxValueSize+1))
	_, err := client.CoreV1().Secrets(ns).Create(ctx, over, metav1.CreateOptions{})
	require.True(t, apierrors.IsInvalid(err), "expected Invalid, got %v", err)
}
func TestEnvtestConcurrentSet(t *testing.T) {
	adminClient, ns := envtestAdmin(t)
	ctx := context.Background()
	// Separate clients behave like separate controller processes.
	client2, err := kubernetes.NewForConfig(rest.CopyConfig(testEnv.Config))
	require.NoError(t, err)
	engines := []*Kubernetes{
		envtestEngine(t, adminClient, ns, "w0", "store-a", Config{}, false),
		envtestEngine(t, client2, ns, "w1", "store-a", Config{}, false),
	}

	written := map[string]bool{}
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for w, e := range engines {
		for i := 0; i < 20; i++ {
			written[fmt.Sprintf("w%d-%d", w, i)] = true
		}
		wg.Add(1)
		go func(w int, e *Kubernetes) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				errs <- e.Set(ctx, "/race/key", []byte(fmt.Sprintf("w%d-%d", w, i)))
			}
		}(w, e)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	got, err := engines[0].Get(ctx, "/race/key")
	require.NoError(t, err)
	require.True(t, written[string(got)], "final value %q was never written", got)
}

// Election and failover against real Leases with default timings.
func TestEnvtestElection(t *testing.T) {
	client, ns := envtestAdmin(t)
	node0 := envtestEngine(t, client, ns, "node0", "elect", Config{}, true)
	require.Eventually(t, func() bool { return node0.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.True(t, node0.IsReady(ctx))

	node1 := envtestEngine(t, client, ns, "node1", "elect", Config{}, true)
	require.Eventually(t, func() bool { return node1.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, node0.Close())
	require.Eventually(t, func() bool { return node1.Leader() == "node1" }, 5*time.Second, 50*time.Millisecond)
}
