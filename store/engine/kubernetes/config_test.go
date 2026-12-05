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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v1"
)

func withNamespaceFile(t *testing.T, content *string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "namespace")
	if content != nil {
		require.NoError(t, os.WriteFile(path, []byte(*content), 0o600))
	}
	old := serviceAccountNamespaceFile
	serviceAccountNamespaceFile = path
	t.Cleanup(func() { serviceAccountNamespaceFile = old })
}

func strPtr(s string) *string { return &s }
func TestConfigDefaults(t *testing.T) {
	t.Run("nil config uses defaults and default namespace", func(t *testing.T) {
		withNamespaceFile(t, nil)
		cfg, err := normalizeConfig(nil)
		require.NoError(t, err)
		require.Equal(t, &Config{
			Namespace:     "default",
			LeaseName:     "kvrocks-controller",
			LeaseDuration: 15 * time.Second,
			RenewDeadline: 10 * time.Second,
			RetryPeriod:   2 * time.Second,
		}, cfg)
	})

	t.Run("namespace is detected from the service account file", func(t *testing.T) {
		withNamespaceFile(t, strPtr("kvrocks-system\n"))
		cfg, err := normalizeConfig(&Config{})
		require.NoError(t, err)
		require.Equal(t, "kvrocks-system", cfg.Namespace)
	})

	t.Run("explicit values win over defaults", func(t *testing.T) {
		withNamespaceFile(t, strPtr("ignored"))
		in := &Config{
			Namespace:     "ns1",
			LeaseName:     "my-lease",
			LeaseDuration: 6 * time.Second,
			RenewDeadline: 4 * time.Second,
			RetryPeriod:   time.Second,
		}
		cfg, err := normalizeConfig(in)
		require.NoError(t, err)
		require.Equal(t, in, cfg)
	})

	t.Run("yaml durations are parsed", func(t *testing.T) {
		var cfg Config
		require.NoError(t, yaml.Unmarshal([]byte(
			"namespace: ns\nlease_name: l\nlease_duration: 20s\nrenew_deadline: 12s\nretry_period: 3s\nkubeconfig: /k\n"), &cfg))
		require.Equal(t, Config{
			Namespace: "ns", LeaseName: "l", Kubeconfig: "/k",
			LeaseDuration: 20 * time.Second, RenewDeadline: 12 * time.Second, RetryPeriod: 3 * time.Second,
		}, cfg)
	})
}
func TestConfigTimingValidation(t *testing.T) {
	withNamespaceFile(t, nil)
	cases := map[string]Config{
		"lease equals renew":          {LeaseDuration: 10 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: time.Second},
		"lease below renew":           {LeaseDuration: 5 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: time.Second},
		"renew at 1.2x retry":         {LeaseDuration: 15 * time.Second, RenewDeadline: 12 * time.Second, RetryPeriod: 10 * time.Second},
		"renew below retry":           {LeaseDuration: 15 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 5 * time.Second},
		"negative retry":              {LeaseDuration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: -time.Second},
		"default renew > short lease": {LeaseDuration: 5 * time.Second},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			c := cfg
			_, err := normalizeConfig(&c)
			require.Error(t, err)
		})
	}

	t.Run("renew just above 1.2x retry is valid", func(t *testing.T) {
		_, err := normalizeConfig(&Config{LeaseDuration: 15 * time.Second, RenewDeadline: 13 * time.Second, RetryPeriod: 10 * time.Second})
		require.NoError(t, err)
	})
}

func TestNewErrors(t *testing.T) {
	withNamespaceFile(t, nil)

	t.Run("empty id", func(t *testing.T) {
		_, err := New("", &Config{})
		require.Error(t, err)
	})

	// Invalid timings must fail before any client is built
	t.Run("invalid timings", func(t *testing.T) {
		_, err := New("id", &Config{LeaseDuration: time.Second, RenewDeadline: 2 * time.Second})
		require.ErrorContains(t, err, "lease_duration")
	})
	t.Run("not in cluster and no kubeconfig", func(t *testing.T) {
		t.Setenv("KUBERNETES_SERVICE_HOST", "")
		t.Setenv("KUBERNETES_SERVICE_PORT", "")
		_, err := New("id", &Config{})
		require.ErrorContains(t, err, "in-cluster")
		require.ErrorContains(t, err, "kubeconfig")
	})

	t.Run("missing kubeconfig file", func(t *testing.T) {
		_, err := New("id", &Config{Kubeconfig: filepath.Join(t.TempDir(), "nope")})
		require.Error(t, err)
	})
}
