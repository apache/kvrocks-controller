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
	"errors"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/apache/kvrocks-controller/consts"
	"github.com/apache/kvrocks-controller/store/engine"
)

const (
	// MaxValueSize is the largest value Set accepts: the API server's limit on
	// the total size of a Secret's data values (keys are not counted).
	MaxValueSize = 1 << 20

	maxSetAttempts = 5
	listPageSize   = 500
)

var ErrValueTooLarge = errors.New("value too large")

func (k *Kubernetes) secrets() typedcorev1.SecretInterface {
	return k.client.CoreV1().Secrets(k.namespace)
}

// owns reports whether s is this store's object for key. A mismatch means a
// hash collision or a foreign object, which must be neither read nor written.
func (k *Kubernetes) owns(s *corev1.Secret, key string) bool {
	return s.Annotations[annotationKey] == key && s.Labels[labelStore] == k.storeName
}

func (k *Kubernetes) Get(ctx context.Context, key string) ([]byte, error) {
	s, err := k.secrets().Get(ctx, secretName(k.storeName, key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, consts.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("kubernetes: get %q: %w", key, err)
	}
	if !k.owns(s, key) {
		return nil, consts.ErrNotFound
	}
	return s.Data[secretDataKey], nil
}

func (k *Kubernetes) Exists(ctx context.Context, key string) (bool, error) {
	_, err := k.Get(ctx, key)
	if errors.Is(err, consts.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Set upserts the value; the last writer wins, like an etcd Put. The update
// carries no resourceVersion (Secrets allow unconditional updates), so
// concurrent writers never conflict. Only Create/Delete races are retried, up
// to maxSetAttempts times.
func (k *Kubernetes) Set(ctx context.Context, key string, value []byte) error {
	if len(value) > MaxValueSize {
		return fmt.Errorf("kubernetes: set %q: %d bytes exceeds the %d byte limit: %w",
			key, len(value), MaxValueSize, ErrValueTooLarge)
	}
	secret := k.newSecret(secretName(k.storeName, key), key, value)
	var err error
	for attempt := 0; attempt < maxSetAttempts; attempt++ {
		_, err = k.secrets().Update(ctx, secret, metav1.UpdateOptions{})
		if !apierrors.IsNotFound(err) {
			break
		}
		_, err = k.secrets().Create(ctx, secret, metav1.CreateOptions{})
		if !apierrors.IsAlreadyExists(err) {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("kubernetes: set %q: %w", key, err)
	}
	return nil
}

func (k *Kubernetes) newSecret(name, key string, value []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: k.namespace,
			Labels: map[string]string{
				labelManagedBy: labelManagedByValue,
				labelStore:     k.storeName,
				labelParent:    parentLabel(parentOf(key)),
			},
			Annotations: map[string]string{annotationKey: key},
		},
		Type: secretType,
		Data: map[string][]byte{secretDataKey: value},
	}
}

func (k *Kubernetes) Delete(ctx context.Context, key string) error {
	err := k.secrets().Delete(ctx, secretName(k.storeName, key), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("kubernetes: delete %q: %w", key, err)
	}
	return nil
}

// List returns the direct children of prefix, sorted by key.
func (k *Kubernetes) List(ctx context.Context, prefix string) ([]engine.Entry, error) {
	parent := normalizePrefix(prefix)
	selector := labels.SelectorFromSet(labels.Set{
		labelStore:  k.storeName,
		labelParent: parentLabel(parent),
	}).String()

	entries := make([]engine.Entry, 0)
	opts := metav1.ListOptions{LabelSelector: selector, Limit: listPageSize}
	for {
		list, err := k.secrets().List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("kubernetes: list %q: %w", prefix, err)
		}
		for i := range list.Items {
			key := list.Items[i].Annotations[annotationKey]
			if parentOf(key) != parent {
				continue // parent label hash collision
			}
			entries = append(entries, engine.Entry{Key: lastSegment(key), Value: list.Items[i].Data[secretDataKey]})
		}
		if list.Continue == "" {
			break
		}
		opts.Continue = list.Continue
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}
