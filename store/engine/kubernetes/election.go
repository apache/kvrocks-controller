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
	"sync"
	"time"

	"go.uber.org/zap"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/apache/kvrocks-controller/logger"
)

func (k *Kubernetes) Leader() string {
	k.leaderMu.RLock()
	defer k.leaderMu.RUnlock()
	return k.leaderID
}

func (k *Kubernetes) LeaderChange() <-chan bool {
	return k.leaderChangeCh
}

func (k *Kubernetes) IsReady(ctx context.Context) bool {
	for {
		select {
		case <-k.quitCh:
			return false
		case <-time.After(100 * time.Millisecond):
			if k.isReady.Load() {
				return true
			}
		case <-ctx.Done():
			return k.isReady.Load()
		}
	}
}

func (k *Kubernetes) start() {
	ctx, cancel := context.WithCancel(context.Background())
	k.cancel = cancel
	k.wg.Add(1)
	go k.electLoop(ctx)
}

// electLoop campaigns for the lease until the engine is closed. A
// LeaderElector returns from Run once it loses the lease, so a new one is
// created for every term.
func (k *Kubernetes) electLoop(ctx context.Context) {
	defer k.wg.Done()
	for ctx.Err() == nil {
		elector, err := k.newElector()
		if err != nil {
			logger.Get().With(zap.Error(err)).Error("Failed to create the leader elector")
			select {
			case <-ctx.Done():
			case <-time.After(k.cfg.RetryPeriod):
			}
			continue
		}
		elector.Run(ctx)
	}
}

func (k *Kubernetes) newElector() (*leaderelection.LeaderElector, error) {
	var (
		mu      sync.Mutex
		elector *leaderelection.LeaderElector
	)
	// client-go invokes OnNewLeader on its own goroutine per transition, so
	// calls may arrive out of order: read the elector's current view instead
	// of trusting the argument.
	observed := func() string {
		mu.Lock()
		defer mu.Unlock()
		return elector.GetLeader()
	}

	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: k.cfg.LeaseName, Namespace: k.namespace},
		Client:     k.client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: k.myID},
	}
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:            lock,
		Name:            k.cfg.LeaseName,
		LeaseDuration:   k.cfg.LeaseDuration,
		RenewDeadline:   k.cfg.RenewDeadline,
		RetryPeriod:     k.cfg.RetryPeriod,
		ReleaseOnCancel: k.releaseOnCancel,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(termCtx context.Context) {
				logger.Get().With(zap.String("id", k.myID)).Info("Became the leader")
				k.startLeading(termCtx)
			},
			OnStoppedLeading: func() {
				logger.Get().With(zap.String("id", k.myID)).Warn("Stopped leading")
				k.stopLeading()
			},
			OnNewLeader: func(string) {
				k.observeLeader(observed())
			},
		},
	})
	if err != nil {
		return nil, err
	}
	mu.Lock()
	elector = le
	mu.Unlock()
	return le, nil
}

// Leadership bookkeeping. This node is reported as leader only between
// OnStartedLeading and OnStoppedLeading of a term: a Lease that still names it
// after it stopped renewing (for example when updates are rejected) must not
// make it act as leader. Other nodes are reported as soon as they are observed.

func (k *Kubernetes) startLeading(termCtx context.Context) {
	k.leaderMu.Lock()
	// client-go starts this callback on its own goroutine; the term may already
	// be over (its context is canceled before OnStoppedLeading runs).
	if termCtx.Err() != nil {
		k.leaderMu.Unlock()
		return
	}
	k.leading = true
	changed := k.setLeaderLocked(k.myID)
	k.leaderMu.Unlock()
	k.notify(changed)
}

func (k *Kubernetes) stopLeading() {
	k.leaderMu.Lock()
	k.leading = false
	changed := false
	if k.leaderID == k.myID {
		changed = k.setLeaderLocked("")
	}
	k.leaderMu.Unlock()
	k.notify(changed)
}

func (k *Kubernetes) observeLeader(id string) {
	k.leaderMu.Lock()
	if id == k.myID && !k.leading {
		// A stale record naming this node; leadership is only claimed through
		// startLeading.
		k.leaderMu.Unlock()
		return
	}
	changed := k.setLeaderLocked(id)
	k.leaderMu.Unlock()
	k.notify(changed)
}

// setLeaderLocked records id as the leader; leaderMu must be held.
func (k *Kubernetes) setLeaderLocked(id string) bool {
	select {
	case <-k.quitCh:
		return false
	default:
	}
	if id != "" {
		k.isReady.Store(true)
	}
	changed := k.leaderID != id
	k.leaderID = id
	return changed
}

// notify tells LeaderChange consumers about a change without ever blocking the
// elector: delivery happens on a separate goroutine that gives up once the
// engine is closed.
func (k *Kubernetes) notify(changed bool) {
	if !changed {
		return
	}
	go func() {
		select {
		case k.leaderChangeCh <- true:
		case <-k.quitCh:
		}
	}()
}
