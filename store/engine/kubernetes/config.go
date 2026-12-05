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
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	defaultNamespace     = "default"
	defaultLeaseName     = "kvrocks-controller"
	defaultLeaseDuration = 15 * time.Second
	defaultRenewDeadline = 10 * time.Second
	defaultRetryPeriod   = 2 * time.Second

	// jitterFactor mirrors leaderelection.JitterFactor, which client-go uses to
	// validate that the renew deadline exceeds the (jittered) retry period.
	jitterFactor = 1.2
)

// serviceAccountNamespaceFile is where Kubernetes mounts the pod's namespace.
// It is a variable so tests can point it elsewhere.
var serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

type Config struct {
	// Namespace holds the metadata Secrets and the leader Lease. Defaults to the
	// pod's own namespace, or "default" outside a pod.
	Namespace string `yaml:"namespace"`
	// Kubeconfig is a path to a kubeconfig file. Empty means in-cluster config.
	Kubeconfig string `yaml:"kubeconfig"`
	// LeaseName names the leader Lease and isolates this controller's keys from
	// other controllers sharing the namespace.
	LeaseName     string        `yaml:"lease_name"`
	LeaseDuration time.Duration `yaml:"lease_duration"`
	RenewDeadline time.Duration `yaml:"renew_deadline"`
	RetryPeriod   time.Duration `yaml:"retry_period"`
}

// normalizeConfig returns a copy of cfg with defaults filled in, or an error if
// the leader election timings are inconsistent.
func normalizeConfig(cfg *Config) (*Config, error) {
	c := Config{}
	if cfg != nil {
		c = *cfg
	}
	if c.Namespace == "" {
		c.Namespace = detectNamespace()
	}
	if c.LeaseName == "" {
		c.LeaseName = defaultLeaseName
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = defaultLeaseDuration
	}
	if c.RenewDeadline == 0 {
		c.RenewDeadline = defaultRenewDeadline
	}
	if c.RetryPeriod == 0 {
		c.RetryPeriod = defaultRetryPeriod
	}

	if errs := validation.IsDNS1123Label(c.LeaseName); len(errs) > 0 {
		return nil, fmt.Errorf("kubernetes: invalid lease_name %q: %s", c.LeaseName, strings.Join(errs, "; "))
	}
	if c.RetryPeriod <= 0 {
		return nil, fmt.Errorf("kubernetes: retry_period must be positive, got %s", c.RetryPeriod)
	}
	if c.LeaseDuration <= c.RenewDeadline {
		return nil, fmt.Errorf("kubernetes: lease_duration (%s) must be greater than renew_deadline (%s)",
			c.LeaseDuration, c.RenewDeadline)
	}
	if float64(c.RenewDeadline) <= jitterFactor*float64(c.RetryPeriod) {
		return nil, fmt.Errorf("kubernetes: renew_deadline (%s) must be greater than %.1f x retry_period (%s)",
			c.RenewDeadline, jitterFactor, c.RetryPeriod)
	}
	return &c, nil
}

func detectNamespace() string {
	data, err := os.ReadFile(serviceAccountNamespaceFile)
	if err != nil {
		return defaultNamespace
	}
	if ns := strings.TrimSpace(string(data)); ns != "" {
		return ns
	}
	return defaultNamespace
}

func buildRestConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubernetes: load kubeconfig %q: %w", kubeconfig, err)
		}
		return restCfg, nil
	}
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		if errors.Is(err, rest.ErrNotInCluster) {
			return nil, fmt.Errorf("kubernetes: in-cluster config is not available and kubernetes.kubeconfig is not set: %w", err)
		}
		return nil, fmt.Errorf("kubernetes: load in-cluster config: %w", err)
	}
	return restCfg, nil
}
