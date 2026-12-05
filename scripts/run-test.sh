# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

set -e -x

if ! command -v gotestsum > /dev/null 2>&1
then
    go install gotest.tools/gotestsum@latest
fi

# Integration tests of the Kubernetes storage engine run against envtest
# (kube-apiserver + etcd binaries); they are skipped when the binaries are
# unavailable.
if [ -z "$KUBEBUILDER_ASSETS" ]; then
    go install sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.20 || true
    GOBIN_DIR=$(go env GOBIN)
    if [ -z "$GOBIN_DIR" ]; then
        GOBIN_DIR="$(go env GOPATH)/bin"
    fi
    if KUBEBUILDER_ASSETS=$("$GOBIN_DIR/setup-envtest" use 1.32.x -p path); then
        export KUBEBUILDER_ASSETS
    else
        unset KUBEBUILDER_ASSETS
        echo "envtest binaries are unavailable; skipping Kubernetes engine integration tests"
    fi
fi

FORMAT="testname"
if [ "$GITHUB_ACTIONS" == "true" ]; then
  FORMAT="github-actions"
fi

gotestsum --format "$FORMAT" -- -covermode=atomic -coverprofile=coverage.out -race -p 1 ./...
