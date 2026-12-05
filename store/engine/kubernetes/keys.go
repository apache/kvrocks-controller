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
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	secretNamePrefix = "kvctl-"
	secretType       = "kvrocks.apache.org/metadata"
	secretDataKey    = "value"

	labelManagedBy      = "app.kubernetes.io/managed-by"
	labelManagedByValue = "kvrocks-controller"
	labelStore          = "kvrocks.apache.org/store"
	labelParent         = "kvrocks.apache.org/parent"
	annotationKey       = "kvrocks.apache.org/key"
)

// secretName maps a key to a valid, deterministic object name. The store name
// is part of the hash so controllers sharing a namespace never share objects.
func secretName(storeName, key string) string {
	sum := sha256.Sum256([]byte(storeName + "\x00" + key))
	return secretNamePrefix + hex.EncodeToString(sum[:])
}

// parentLabel maps a parent path to a label value (at most 63 characters).
func parentLabel(parent string) string {
	sum := sha256.Sum256([]byte(parent))
	return hex.EncodeToString(sum[:])[:validation.LabelValueMaxLength]
}

// parentOf returns the key without its last "/segment".
func parentOf(key string) string {
	idx := strings.LastIndex(key, "/")
	if idx < 0 {
		return ""
	}
	return key[:idx]
}

func lastSegment(key string) string {
	return key[strings.LastIndex(key, "/")+1:]
}

// normalizePrefix drops trailing slashes so "/a/b/" lists the same keys as "/a/b".
func normalizePrefix(prefix string) string {
	return strings.TrimRight(prefix, "/")
}
