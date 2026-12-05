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
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"k8s.io/klog/v2"
)

// routeKlogToZap sends klog output (client-go, leader election) to l, so it
// shares the controller's format and log destination instead of going to
// stderr. klog verbosity V(n) maps to zap level -n, so only V(0) entries pass a
// logger at info level. Stack traces are dropped below DPanic: client-go logs
// expected conditions (such as losing a lease-creation race) at error level.
func routeKlogToZap(l *zap.Logger) {
	klog.SetLogger(zapr.NewLogger(l.WithOptions(zap.AddCallerSkip(1), zap.AddStacktrace(zapcore.DPanicLevel))))
}
