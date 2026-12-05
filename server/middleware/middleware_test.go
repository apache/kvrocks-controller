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

package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/apache/kvrocks-controller/consts"
	"github.com/apache/kvrocks-controller/store"
	"github.com/apache/kvrocks-controller/store/engine"
)

// followerEngine is a follower whose leader registered the given session ID.
type followerEngine struct {
	*engine.Mock
	leader string
}

func (e *followerEngine) ID() string     { return "rand0001/10.0.0.1:9379" }
func (e *followerEngine) Leader() string { return e.leader }

func serveWithLeader(t *testing.T, leader string, method, path string) (*httptest.ResponseRecorder, bool) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	s := store.NewClusterStore(&followerEngine{Mock: engine.NewMock(), leader: leader})
	handled := false
	r := gin.New()
	r.Use(func(c *gin.Context) { c.Set(consts.ContextKeyStore, s) }, RedirectIfNotLeader)
	r.Any("/*path", func(c *gin.Context) {
		handled = true
		c.Status(http.StatusCreated)
	})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w, handled
}

// A follower must redirect to the leader's address and must not run the
// handler itself.
func TestRedirectIfNotLeaderFollower(t *testing.T) {
	w, handled := serveWithLeader(t, "rand0002/10.0.0.2:9379", http.MethodPost, "/api/v1/namespaces?x=1")
	require.False(t, handled, "the follower must not handle the request")
	require.Equal(t, http.StatusTemporaryRedirect, w.Code)
	require.Equal(t, "http://10.0.0.2:9379/api/v1/namespaces?x=1", w.Header().Get("Location"))
}

func TestRedirectIfNotLeaderLegacySessionID(t *testing.T) {
	// Old session IDs are the bare address.
	w, handled := serveWithLeader(t, "10.0.0.2:9379", http.MethodGet, "/api/v1/namespaces")
	require.False(t, handled)
	require.Equal(t, http.StatusTemporaryRedirect, w.Code)
	require.Equal(t, "http://10.0.0.2:9379/api/v1/namespaces", w.Header().Get("Location"))
}

func TestRedirectIfNotLeaderLeader(t *testing.T) {
	w, handled := serveWithLeader(t, "rand0001/10.0.0.1:9379", http.MethodPost, "/api/v1/namespaces")
	require.True(t, handled)
	require.Equal(t, http.StatusCreated, w.Code)
}

func TestRedirectIfNotLeaderNoLeader(t *testing.T) {
	w, handled := serveWithLeader(t, "", http.MethodPost, "/api/v1/namespaces")
	require.False(t, handled)
	require.Equal(t, http.StatusBadRequest, w.Code)
}
