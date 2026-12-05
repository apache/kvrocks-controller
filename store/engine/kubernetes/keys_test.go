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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/validation"
)

func TestKeysSecretName(t *testing.T) {
	key := "/kvrocks/metadata/ns0/cluster/c0"
	name := secretName("store-a", key)

	require.True(t, strings.HasPrefix(name, "kvctl-"))
	require.Empty(t, validation.IsDNS1123Subdomain(name), "secret name must be a valid object name")
	require.Equal(t, name, secretName("store-a", key), "name must be deterministic")
	require.NotEqual(t, name, secretName("store-b", key), "stores must not share objects")
	require.NotEqual(t, name, secretName("store-a", key+"x"))
}

func TestKeysParent(t *testing.T) {
	cases := map[string]string{
		"/a/b/c0": "/a/b",
		"/a":      "",
		"a":       "",
		"a/b":     "a",
		"/a/b/":   "/a/b",
	}
	for key, want := range cases {
		require.Equal(t, want, parentOf(key), key)
	}
}

func TestKeysLastSegment(t *testing.T) {
	require.Equal(t, "c0", lastSegment("/a/b/c0"))
	require.Equal(t, "a", lastSegment("a"))
}

func TestKeysNormalizePrefix(t *testing.T) {
	require.Equal(t, "/a/b", normalizePrefix("/a/b/"))
	require.Equal(t, "/a/b", normalizePrefix("/a/b//"))
	require.Equal(t, "/a/b", normalizePrefix("/a/b"))
	require.Equal(t, "", normalizePrefix("/"))
}

// Children of /a/b and of /a/bc must have different parent labels, and
// a trailing slash on the prefix must map to the same label.
func TestKeysParentLabel(t *testing.T) {
	ab := parentLabel("/a/b")
	require.LessOrEqual(t, len(ab), validation.LabelValueMaxLength)
	require.Empty(t, validation.IsValidLabelValue(ab))
	require.Equal(t, ab, parentLabel(parentOf("/a/b/c0")))
	require.Equal(t, ab, parentLabel(normalizePrefix("/a/b/")))
	require.NotEqual(t, ab, parentLabel("/a/bc"))
	require.NotEqual(t, ab, parentLabel("/a"))
}

func TestKeysLeaseNameValidation(t *testing.T) {
	withNamespaceFile(t, nil)
	for _, bad := range []string{"Upper", "with/slash", strings.Repeat("a", 64), "-leading"} {
		_, err := normalizeConfig(&Config{LeaseName: bad})
		require.ErrorContains(t, err, "lease_name", bad)
	}
	_, err := normalizeConfig(&Config{LeaseName: "kvrocks-controller-2"})
	require.NoError(t, err)
}
