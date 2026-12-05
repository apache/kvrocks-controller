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
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"k8s.io/klog/v2"
)

// captureStderr returns what fn writes to os.Stderr.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	old := os.Stderr
	os.Stderr = w
	fn()
	os.Stderr = old
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(out)
}
func TestKlogToZap(t *testing.T) {
	t.Cleanup(klog.ClearLogger)
	core, logs := observer.New(zapcore.InfoLevel)
	// Like the production logger, attach stack traces from error level.
	routeKlogToZap(zap.New(core, zap.AddStacktrace(zapcore.ErrorLevel)))

	stderr := captureStderr(t, func() {
		klog.InfoS("probe-info", "lease", "kvctl")
		klog.Infof("probe-%s", "formatted")
		klog.ErrorS(errors.New("boom"), "probe-error")
		klog.V(4).Info("probe-verbose")
		klog.Flush()
	})
	require.Empty(t, stderr, "klog must not write to stderr itself")

	byMsg := map[string]observer.LoggedEntry{}
	for _, e := range logs.All() {
		byMsg[e.Message] = e
	}
	require.Contains(t, byMsg, "probe-info")
	require.Equal(t, zapcore.InfoLevel, byMsg["probe-info"].Level)
	require.Equal(t, "kvctl", byMsg["probe-info"].ContextMap()["lease"])
	require.Contains(t, byMsg, "probe-formatted")
	require.Contains(t, byMsg, "probe-error")
	require.Equal(t, zapcore.ErrorLevel, byMsg["probe-error"].Level)
	require.Empty(t, byMsg["probe-error"].Stack, "client-go errors are expected conditions, not worth a stack trace")
	require.NotContains(t, byMsg, "probe-verbose", "verbose klog levels are below info")
}

// New installs the zap bridge.
func TestNewRoutesKlogToZap(t *testing.T) {
	t.Cleanup(klog.ClearLogger)
	klog.ClearLogger()
	withNamespaceFile(t, nil)
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://127.0.0.1:1\ncontexts:\n- name: c\n  context:\n    cluster: c\n    user: u\ncurrent-context: c\nusers:\n- name: u\n  user:\n    token: t\n"), 0o600))

	logProbe := func() string {
		return captureStderr(t, func() {
			klog.InfoS("probe-new")
			klog.Flush()
		})
	}
	require.Contains(t, logProbe(), "probe-new", "without the bridge klog writes to stderr itself")

	k, err := New("node0", &Config{Kubeconfig: kubeconfig})
	require.NoError(t, err)
	defer func() { require.NoError(t, k.Close()) }()

	require.Empty(t, logProbe(), "after New klog must hand entries to zap")
}
