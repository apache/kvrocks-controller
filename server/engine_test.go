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

package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/kvrocks-controller/config"
	k8sengine "github.com/apache/kvrocks-controller/store/engine/kubernetes"
)

func TestNewEngineKubernetes(t *testing.T) {
	// The engine must be built without contacting the API server, so an
	// unreachable endpoint is enough.
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://127.0.0.1:1
contexts:
- name: c
  context:
    cluster: c
    user: u
current-context: c
users:
- name: u
  user:
    token: t
`), 0o600))

	for _, storageType := range []string{"kubernetes", "Kubernetes"} {
		cfg := config.Default()
		cfg.StorageType = storageType
		cfg.Kubernetes = &k8sengine.Config{Namespace: "ns", Kubeconfig: kubeconfig}
		e, err := newEngine(cfg, "rand/127.0.0.1:9379")
		require.NoError(t, err, storageType)
		require.IsType(t, &k8sengine.Kubernetes{}, e)
		require.Equal(t, "rand/127.0.0.1:9379", e.ID())
		require.NoError(t, e.Close())
	}
}

// A kubernetes storage type outside a cluster and
// without kubeconfig must fail instead of falling back to another engine.
func TestNewEngineKubernetesNotInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	cfg := config.Default()
	cfg.StorageType = "kubernetes"
	_, err := newEngine(cfg, "rand/127.0.0.1:9379")
	require.ErrorContains(t, err, "in-cluster")
}
