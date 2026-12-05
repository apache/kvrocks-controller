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
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/kvrocks-controller/config"
	"github.com/apache/kvrocks-controller/controller"
	"github.com/apache/kvrocks-controller/store"
	"github.com/apache/kvrocks-controller/store/engine"
)

type closeTrackingEngine struct {
	*engine.Mock
	closed int
}

func (e *closeTrackingEngine) Close() error {
	e.closed++
	return e.Mock.Close()
}

// Stop must close the storage engine so that it gives up leadership (for
// example releases its Lease or etcd session) instead of making followers wait
// for it to expire.
func TestStopClosesStorageEngine(t *testing.T) {
	e := &closeTrackingEngine{Mock: engine.NewMock()}
	clusterStore := store.NewClusterStore(e)
	ctrl, err := controller.New(clusterStore, config.Default().Controller)
	require.NoError(t, err)
	srv := &Server{store: clusterStore, controller: ctrl, httpServer: &http.Server{}}

	require.NoError(t, srv.Stop())
	require.Equal(t, 1, e.closed)
}
