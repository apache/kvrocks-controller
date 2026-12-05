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

// Package kubernetes implements a storage engine that keeps metadata in
// Kubernetes Secrets (one per key) and elects the leader through a
// coordination.k8s.io Lease.
package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"k8s.io/client-go/kubernetes"

	"github.com/apache/kvrocks-controller/logger"
)

type Kubernetes struct {
	client    kubernetes.Interface
	namespace string
	storeName string
	myID      string
	cfg       *Config

	leaderMu sync.RWMutex
	leaderID string
	leading  bool // guarded by leaderMu: this node holds the lease in the current term
	isReady  atomic.Bool
	// releaseOnCancel gives up the lease on Close so a follower takes over
	// without waiting for it to expire. Tests disable it to simulate a crash.
	releaseOnCancel bool

	leaderChangeCh chan bool
	quitCh         chan struct{}
	cancel         context.CancelFunc
	closeOnce      sync.Once
	wg             sync.WaitGroup
}

func New(id string, cfg *Config) (*Kubernetes, error) {
	if len(id) == 0 {
		return nil, errors.New("id must NOT be a empty string")
	}
	c, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	routeKlogToZap(logger.Get())
	restCfg, err := buildRestConfig(c.Kubeconfig)
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("kubernetes: create client: %w", err)
	}
	k := newWithClient(id, c, client)
	k.start()
	return k, nil
}

// newWithClient builds the engine on top of an existing client without
// starting leader election. cfg must already be normalized.
func newWithClient(id string, cfg *Config, client kubernetes.Interface) *Kubernetes {
	return &Kubernetes{
		client:          client,
		namespace:       cfg.Namespace,
		storeName:       cfg.LeaseName,
		myID:            id,
		cfg:             cfg,
		releaseOnCancel: true,
		leaderChangeCh:  make(chan bool),
		quitCh:          make(chan struct{}),
		cancel:          func() {},
	}
}

func (k *Kubernetes) ID() string {
	return k.myID
}

func (k *Kubernetes) Close() error {
	k.closeOnce.Do(func() {
		close(k.quitCh)
		k.cancel()
		k.wg.Wait()
	})
	return nil
}
