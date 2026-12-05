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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/apache/kvrocks-controller/consts"
	"github.com/apache/kvrocks-controller/store/engine"
)

const testNamespace = "kvctl-test"

var secretsResource = schema.GroupResource{Resource: "secrets"}

// newKVEngine builds an engine without starting leader election, which the KV
// methods do not depend on.
func newKVEngine(t *testing.T, client *fake.Clientset, leaseName string) *Kubernetes {
	t.Helper()
	cfg, err := normalizeConfig(&Config{Namespace: testNamespace, LeaseName: leaseName})
	require.NoError(t, err)
	return newWithClient("id-"+leaseName, cfg, client)
}

func countActions(client *fake.Clientset, verb string) int {
	n := 0
	for _, a := range client.Actions() {
		if a.GetVerb() == verb && a.GetResource().Resource == "secrets" {
			n++
		}
	}
	return n
}
func TestKVBasicOperations(t *testing.T) {
	ctx := context.Background()
	e := newKVEngine(t, fake.NewSimpleClientset(), "store-a")

	_, err := e.Get(ctx, "/a/b/c0")
	require.ErrorIs(t, err, consts.ErrNotFound)
	ok, err := e.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, e.Set(ctx, "/a/b/c0", []byte("v1")))
	got, err := e.Get(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
	ok, err = e.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, e.Set(ctx, "/a/b/c0", []byte("v2")))
	got, err = e.Get(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)

	require.NoError(t, e.Delete(ctx, "/a/b/c0"))
	ok, err = e.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, e.Delete(ctx, "/a/b/c0"), "deleting a missing key succeeds")
}
func TestKVSecretLayout(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	e := newKVEngine(t, client, "store-a")
	key := "/kvrocks/metadata/ns0/cluster/c0"
	require.NoError(t, e.Set(ctx, key, []byte(`{"name":"c0"}`)))

	s, err := client.CoreV1().Secrets(testNamespace).Get(ctx, secretName("store-a", key), metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, corev1.SecretType("kvrocks.apache.org/metadata"), s.Type)
	require.Equal(t, map[string]string{
		"app.kubernetes.io/managed-by": "kvrocks-controller",
		"kvrocks.apache.org/store":     "store-a",
		"kvrocks.apache.org/parent":    parentLabel("/kvrocks/metadata/ns0/cluster"),
	}, s.Labels)
	require.Equal(t, key, s.Annotations["kvrocks.apache.org/key"])
	require.JSONEq(t, `{"name":"c0"}`, string(s.Data["value"]))
}

// A Secret whose annotation names another key (hash collision or a foreign
// object) must not be returned.
func TestKVCollisionGuard(t *testing.T) {
	ctx := context.Background()
	key := "/a/b/c0"
	foreign := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        secretName("store-a", key),
			Namespace:   testNamespace,
			Labels:      map[string]string{"kvrocks.apache.org/store": "store-a"},
			Annotations: map[string]string{"kvrocks.apache.org/key": "/other"},
		},
		Data: map[string][]byte{"value": []byte("foreign")},
	}
	e := newKVEngine(t, fake.NewSimpleClientset(foreign), "store-a")

	_, err := e.Get(ctx, key)
	require.ErrorIs(t, err, consts.ErrNotFound)
	ok, err := e.Exists(ctx, key)
	require.NoError(t, err)
	require.False(t, ok)
}
func TestListDirectChildren(t *testing.T) {
	ctx := context.Background()
	e := newKVEngine(t, fake.NewSimpleClientset(), "store-a")
	for _, k := range []string{"/a/b", "/a/b/c0", "/a/b/c1", "/a/b/c2", "/a/b/c0/deep", "/a/bc/x", "/a/x"} {
		require.NoError(t, e.Set(ctx, k, []byte("v:"+k)))
	}

	want := []engine.Entry{
		{Key: "c0", Value: []byte("v:/a/b/c0")},
		{Key: "c1", Value: []byte("v:/a/b/c1")},
		{Key: "c2", Value: []byte("v:/a/b/c2")},
	}
	got, err := e.List(ctx, "/a/b")
	require.NoError(t, err)
	require.Equal(t, want, got)

	got, err = e.List(ctx, "/a/b/")
	require.NoError(t, err)
	require.Equal(t, want, got, "trailing slash must not change the result")

	got, err = e.List(ctx, "/nothing")
	require.NoError(t, err)
	require.Empty(t, got)
	require.NotNil(t, got)
}

// An object carrying the right labels but a key under another parent (a parent
// label hash collision) must not be listed.
func TestListParentCollisionGuard(t *testing.T) {
	ctx := context.Background()
	impostor := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kvctl-impostor",
			Namespace: testNamespace,
			Labels: map[string]string{
				"kvrocks.apache.org/store":  "store-a",
				"kvrocks.apache.org/parent": parentLabel("/a/b"),
			},
			Annotations: map[string]string{"kvrocks.apache.org/key": "/zzz/c9"},
		},
	}
	e := newKVEngine(t, fake.NewSimpleClientset(impostor), "store-a")
	require.NoError(t, e.Set(ctx, "/a/b/c0", []byte("v")))

	got, err := e.List(ctx, "/a/b")
	require.NoError(t, err)
	require.Equal(t, []engine.Entry{{Key: "c0", Value: []byte("v")}}, got)
}
func TestIsolationByLeaseName(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	a := newKVEngine(t, client, "store-a")
	b := newKVEngine(t, client, "store-b")

	require.NoError(t, a.Set(ctx, "/a/b/c0", []byte("from-a")))
	require.NoError(t, b.Set(ctx, "/a/b/c0", []byte("from-b")))
	require.NoError(t, a.Set(ctx, "/a/b/only-a", []byte("x")))

	got, err := a.Get(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.Equal(t, []byte("from-a"), got)
	got, err = b.Get(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.Equal(t, []byte("from-b"), got)

	entries, err := b.List(ctx, "/a/b")
	require.NoError(t, err)
	require.Equal(t, []engine.Entry{{Key: "c0", Value: []byte("from-b")}}, entries)

	require.NoError(t, b.Delete(ctx, "/a/b/c0"))
	ok, err := a.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.True(t, ok, "deleting in store-b must not touch store-a")
}
func TestValueSizeBound(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, 1048576, MaxValueSize)

	for _, size := range []int{MaxValueSize - 1, MaxValueSize} {
		e := newKVEngine(t, fake.NewSimpleClientset(), "store-a")
		v := bytes.Repeat([]byte("x"), size)
		require.NoError(t, e.Set(ctx, "/k", v), size)
		got, err := e.Get(ctx, "/k")
		require.NoError(t, err)
		require.Len(t, got, size)
	}

	t.Run("beyond the bound is rejected without any write", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		e := newKVEngine(t, client, "store-a")
		require.NoError(t, e.Set(ctx, "/k", []byte("old")))
		client.ClearActions()

		err := e.Set(ctx, "/k", bytes.Repeat([]byte("x"), MaxValueSize+1))
		require.ErrorIs(t, err, ErrValueTooLarge)
		require.Empty(t, client.Actions(), "no API call may be made")

		err = e.Set(ctx, "/new", bytes.Repeat([]byte("x"), MaxValueSize+1))
		require.ErrorIs(t, err, ErrValueTooLarge)
		got, err := e.Get(ctx, "/k")
		require.NoError(t, err)
		require.Equal(t, []byte("old"), got)
		ok, err := e.Exists(ctx, "/new")
		require.NoError(t, err)
		require.False(t, ok)
	})
}
func TestErrorsArePropagated(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	e := newKVEngine(t, client, "store-a")
	require.NoError(t, e.Set(ctx, "/a/b/c0", []byte("v")))

	client.PrependReactor("*", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(secretsResource, "x", errors.New("rbac"))
	})

	checks := map[string]error{}
	_, checks["get"] = e.Get(ctx, "/a/b/c0")
	_, checks["exists"] = e.Exists(ctx, "/a/b/c0")
	checks["set"] = e.Set(ctx, "/a/b/c0", []byte("v2"))
	checks["delete"] = e.Delete(ctx, "/a/b/c0")
	_, checks["list"] = e.List(ctx, "/a/b")
	for op, err := range checks {
		require.Error(t, err, op)
		require.NotErrorIs(t, err, consts.ErrNotFound, op)
		require.True(t, apierrors.IsForbidden(err), "%s: the API error must stay inspectable: %v", op, err)
	}
}

// Set is an unconditional update (no resourceVersion), so concurrent writers
// never conflict; only Create/Delete races are retried.
func TestSetRetry(t *testing.T) {
	ctx := context.Background()

	t.Run("update is unconditional", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		e := newKVEngine(t, client, "store-a")
		require.NoError(t, e.Set(ctx, "/k", []byte("v1")))
		var sentRV []string
		client.PrependReactor("update", "secrets", func(a k8stesting.Action) (bool, runtime.Object, error) {
			update, ok := a.(k8stesting.UpdateAction)
			require.True(t, ok)
			obj, ok := update.GetObject().(*corev1.Secret)
			require.True(t, ok)
			sentRV = append(sentRV, obj.ResourceVersion)
			return false, nil, nil
		})
		require.NoError(t, e.Set(ctx, "/k", []byte("v2")))
		require.Equal(t, []string{""}, sentRV)
		got, err := e.Get(ctx, "/k")
		require.NoError(t, err)
		require.Equal(t, []byte("v2"), got)
	})

	t.Run("create race falls back to update", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		e := newKVEngine(t, client, "store-a")
		raced := false
		client.PrependReactor("create", "secrets", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if raced {
				return false, nil, nil
			}
			raced = true
			// Another writer creates the same key first.
			create, ok := a.(k8stesting.CreateAction)
			require.True(t, ok)
			obj, ok := create.GetObject().DeepCopyObject().(*corev1.Secret)
			require.True(t, ok)
			obj.Data = map[string][]byte{"value": []byte("other")}
			require.NoError(t, client.Tracker().Add(obj))
			return true, nil, apierrors.NewAlreadyExists(secretsResource, obj.Name)
		})
		require.NoError(t, e.Set(ctx, "/k", []byte("mine")))
		got, err := e.Get(ctx, "/k")
		require.NoError(t, err)
		require.Equal(t, []byte("mine"), got)
	})

	t.Run("gives up after 5 attempts", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		e := newKVEngine(t, client, "store-a")
		// The object keeps being deleted before each update and recreated
		// before each create.
		client.PrependReactor("update", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewNotFound(secretsResource, "x")
		})
		client.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewAlreadyExists(secretsResource, "x")
		})
		err := e.Set(ctx, "/k", []byte("v"))
		require.Error(t, err)
		require.True(t, apierrors.IsAlreadyExists(err), "last error must stay inspectable: %v", err)
		require.Equal(t, 5, countActions(client, "update"))
		require.Equal(t, 5, countActions(client, "create"))
	})
}
