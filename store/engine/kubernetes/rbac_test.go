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
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	sigsyaml "sigs.k8s.io/yaml"
)

const rbacServiceAccount = "kvrocks-controller"

// addUserMu serializes envtest's AddUser, which is not safe for concurrent use.
var addUserMu sync.Mutex

// requiredRules is the namespaced RBAC the engine needs. It is the source of
// truth for the rules documented in the README.
var requiredRules = []rbacv1.PolicyRule{
	{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "list", "create", "update", "delete"}},
	{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"get", "create", "update"}},
}

// serviceAccountClient binds rules to a ServiceAccount in a fresh namespace and
// returns a client authenticated as that ServiceAccount, plus an admin client.
func serviceAccountClient(t *testing.T, rules []rbacv1.PolicyRule) (sa, admin kubernetes.Interface, ns string) {
	t.Helper()
	admin, ns = envtestAdmin(t)
	ctx := context.Background()
	_, err := admin.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: rbacServiceAccount},
		Rules:      rules,
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: rbacServiceAccount},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: rbacServiceAccount},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: rbacServiceAccount, Namespace: ns}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	addUserMu.Lock()
	defer addUserMu.Unlock()
	user, err := testEnv.AddUser(envtest.User{
		Name:   fmt.Sprintf("system:serviceaccount:%s:%s", ns, rbacServiceAccount),
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + ns, "system:authenticated"},
	}, nil)
	require.NoError(t, err)
	sa, err = kubernetes.NewForConfig(user.Config())
	require.NoError(t, err)
	return sa, admin, ns
}

func withoutVerb(resource, verb string) []rbacv1.PolicyRule {
	out := make([]rbacv1.PolicyRule, 0, len(requiredRules))
	for _, r := range requiredRules {
		r = *r.DeepCopy()
		if r.Resources[0] == resource {
			verbs := r.Verbs[:0]
			for _, v := range r.Verbs {
				if v != verb {
					verbs = append(verbs, v)
				}
			}
			r.Verbs = verbs
		}
		out = append(out, r)
	}
	return out
}

// The documented rules are sufficient.
func TestEnvtestRBACSufficient(t *testing.T) {
	if testEnv == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; skipping envtest integration test")
	}
	client, _, ns := serviceAccountClient(t, requiredRules)
	ctx := context.Background()
	k := envtestEngine(t, client, ns, "node0", "kvctl", fastTimings, true)

	require.Eventually(t, func() bool { return k.Leader() == "node0" }, 5*time.Second, 50*time.Millisecond)
	require.NoError(t, k.Set(ctx, "/a/b/c0", []byte("v1")))
	require.NoError(t, k.Set(ctx, "/a/b/c0", []byte("v2")))
	got, err := k.Get(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)
	entries, err := k.List(ctx, "/a/b")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.NoError(t, k.Delete(ctx, "/a/b/c0"))
	ok, err := k.Exists(ctx, "/a/b/c0")
	require.NoError(t, err)
	require.False(t, ok)
	// Leadership survives several renewals with these rules.
	require.Never(t, func() bool { return k.Leader() != "node0" }, 2*fastTimings.LeaseDuration, 100*time.Millisecond)
}

// Every documented verb is necessary.
func TestEnvtestRBACEachVerbRequired(t *testing.T) {
	if testEnv == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; skipping envtest integration test")
	}
	secretOps := map[string]func(context.Context, *Kubernetes) error{
		"get":    func(ctx context.Context, k *Kubernetes) error { _, err := k.Get(ctx, "/a/b/c0"); return err },
		"list":   func(ctx context.Context, k *Kubernetes) error { _, err := k.List(ctx, "/a/b"); return err },
		"create": func(ctx context.Context, k *Kubernetes) error { return k.Set(ctx, "/a/b/new", []byte("v")) },
		"update": func(ctx context.Context, k *Kubernetes) error { return k.Set(ctx, "/a/b/c0", []byte("v2")) },
		"delete": func(ctx context.Context, k *Kubernetes) error { return k.Delete(ctx, "/a/b/c0") },
	}
	for _, verb := range requiredRules[0].Verbs {
		verb := verb
		t.Run("secrets/"+verb, func(t *testing.T) {
			t.Parallel()
			client, admin, ns := serviceAccountClient(t, withoutVerb("secrets", verb))
			seed := envtestEngine(t, admin, ns, "admin", "kvctl", Config{}, false)
			target := envtestEngine(t, client, ns, "node0", "kvctl", Config{}, false)
			ctx := context.Background()
			// Seed an existing key with admin rights.
			require.NoError(t, seed.Set(ctx, "/a/b/c0", []byte("v")))

			err := secretOps[verb](ctx, target)
			require.True(t, apierrors.IsForbidden(err), "expected Forbidden without secrets/%s, got %v", verb, err)
		})
	}

	ctx := context.Background()
	leaseCalls := map[string]func(kubernetes.Interface, string) error{
		"get": func(c kubernetes.Interface, ns string) error {
			_, err := c.CoordinationV1().Leases(ns).Get(ctx, "kvctl", metav1.GetOptions{})
			return err
		},
		"create": func(c kubernetes.Interface, ns string) error {
			_, err := c.CoordinationV1().Leases(ns).Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "probe"}}, metav1.CreateOptions{})
			return err
		},
		"update": func(c kubernetes.Interface, ns string) error {
			_, err := c.CoordinationV1().Leases(ns).Update(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "kvctl"}}, metav1.UpdateOptions{})
			return err
		},
	}
	for _, verb := range requiredRules[1].Verbs {
		verb := verb
		t.Run("leases/"+verb, func(t *testing.T) {
			t.Parallel()
			client, _, ns := serviceAccountClient(t, withoutVerb("leases", verb))
			require.True(t, apierrors.IsForbidden(leaseCalls[verb](client, ns)), "lease %s must be forbidden", verb)

			// Without the verb the engine cannot hold leadership: it either
			// never acquires the lease or loses it at the first renewal.
			k := envtestEngine(t, client, ns, "node0", "kvctl", fastTimings, true)
			time.Sleep(fastTimings.RenewDeadline + 2*time.Second)
			require.Never(t, func() bool { return k.Leader() == "node0" }, fastTimings.LeaseDuration, 50*time.Millisecond)
		})
	}
}

// The Role documented in the README is exactly the verified rule set.
func TestReadmeRBACMatchesRequiredRules(t *testing.T) {
	readme, err := os.ReadFile("../../../README.md")
	require.NoError(t, err)
	text := string(readme)
	start := strings.Index(text, "#### Required RBAC")
	require.GreaterOrEqual(t, start, 0, "README must have a Required RBAC section")
	block := text[start:]
	open := strings.Index(block, "```yaml\n")
	require.GreaterOrEqual(t, open, 0)
	block = block[open+len("```yaml\n"):]
	block = block[:strings.Index(block, "```")]

	var role rbacv1.Role
	require.NoError(t, sigsyaml.UnmarshalStrict([]byte(block), &role))
	require.Equal(t, "Role", role.Kind)
	require.Equal(t, requiredRules, role.Rules)

	for _, want := range []string{"storage_type: kubernetes", "status.podIP", "KVROCKS_CONTROLLER_HTTP_HOST", "KVROCKS_CONTROLLER_HTTP_PORT",
		"namespace:", "kubeconfig:", "lease_name:", "lease_duration:", "renew_deadline:", "retry_period:"} {
		require.Contains(t, text, want)
	}
}
