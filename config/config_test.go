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
package config

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v1"

	k8sengine "github.com/apache/kvrocks-controller/store/engine/kubernetes"
)

func TestDefaultControllerConfigSet(t *testing.T) {
	cfg := Default()
	expectedControllerConfig := &ControllerConfig{
		FailOver: &FailOverConfig{
			PingIntervalSeconds: 3,
			MaxPingCount:        5,
		},
	}

	assert.Equal(t, expectedControllerConfig, cfg.Controller)
}
func TestKubernetesConfigParse(t *testing.T) {
	cfg := Default()
	require.NoError(t, yaml.Unmarshal([]byte(`
storage_type: kubernetes
kubernetes:
  namespace: kvrocks
  kubeconfig: /etc/kube/config
  lease_name: kvctl
  lease_duration: 20s
  renew_deadline: 12s
  retry_period: 3s
`), cfg))
	require.Equal(t, "kubernetes", cfg.StorageType)
	require.Equal(t, &k8sengine.Config{
		Namespace:     "kvrocks",
		Kubeconfig:    "/etc/kube/config",
		LeaseName:     "kvctl",
		LeaseDuration: 20 * time.Second,
		RenewDeadline: 12 * time.Second,
		RetryPeriod:   3 * time.Second,
	}, cfg.Kubernetes)
}
func TestKubernetesExampleConfig(t *testing.T) {
	content, err := os.ReadFile("config-kubernetes.yaml")
	require.NoError(t, err)

	cfg := Default()
	require.NoError(t, yaml.Unmarshal(content, cfg))
	require.Equal(t, "kubernetes", cfg.StorageType)
	require.NotNil(t, cfg.Kubernetes)
	require.Equal(t, "kvrocks-controller", cfg.Kubernetes.LeaseName)
	require.Equal(t, 15*time.Second, cfg.Kubernetes.LeaseDuration)
	require.Equal(t, 10*time.Second, cfg.Kubernetes.RenewDeadline)
	require.Equal(t, 2*time.Second, cfg.Kubernetes.RetryPeriod)

	// addr must be absent so the pod-IP env variables take effect.
	require.NotContains(t, string(content), "\naddr:")

	// Every field must appear explicitly so the example documents all of them.
	var raw map[string]map[string]interface{}
	require.NoError(t, yaml.Unmarshal(content, &raw))
	section := raw["kubernetes"]
	for _, field := range []string{"namespace", "kubeconfig", "lease_name", "lease_duration", "renew_deadline", "retry_period"} {
		_, ok := section[field]
		require.True(t, ok, "kubernetes.%s is missing from the example config", field)
	}
}
