#!/usr/bin/env bash
# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."
cluster=native-kfp
namespace=kfp-argo
kubeconfig=$(mktemp)
export KUBECONFIG="$kubeconfig"
# KFP_TEST_K8S_VERSION selects a kindest/node release (CI runs stock's matrix);
# unset, kind uses the node image its release defaults to.
node_image=()
if [[ -n "${KFP_TEST_K8S_VERSION:-}" ]]; then
  node_image=(--image "kindest/node:$KFP_TEST_K8S_VERSION")
fi
kind create cluster --name "$cluster" --kubeconfig "$kubeconfig" --wait 120s "${node_image[@]}"
context="kind-$cluster"
forward_pid=''
cleanup() {
  local status=$?
  if [[ -n "$forward_pid" ]]; then kill "$forward_pid" 2>/dev/null || true; fi
  if [[ $status -ne 0 ]]; then
    # The cluster is gone once this returns, so the diagnostics live here.
    echo "::group::Cluster diagnostics"
    kubectl --context "$context" -n "$namespace" get pods,workflows,events || true
    kubectl --context "$context" -n "$namespace" logs deployment/workflow-controller --tail=100 || true
    kubectl --context "$context" get apiservice v1alpha1.pipelines.kubeflow.org -o yaml || true
    kubectl --context "$context" get mutatingwebhookconfiguration "kfp-apiserver-$namespace" -o yaml || true
    kubectl --context "$context" -n "$namespace" logs deployment/kfp-apiserver --tail=100 || true
    if [[ "${KFP_TEST_ISTIO:-}" == "true" ]]; then
      kubectl --context "$context" -n istio-system get pods || true
      kubectl --context "$context" -n kubeflow get pods,profiles.kubeflow.org || true
      kubectl --context "$context" -n kubeflow logs -l app.kubernetes.io/name=profile-controller --tail=50 || true
    fi
    echo "::endgroup::"
  fi
  kind delete cluster --name "$cluster"
  rm -f "$kubeconfig"
}
trap cleanup EXIT
port=${KFP_TEST_PORT:-$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')}
uv build --package kfp --wheel
npm --prefix frontend run build
docker build -f samples/argo-native/Dockerfile -t kfp-argo-demo:dev .
docker build -f samples/argo-native/Dockerfile.ui -t kfp-argo-ui:test .
docker build -f samples/argo-native/Dockerfile.api -t kfp-apiserver:test .
uv run python samples/argo-native/compile_demo.py --output /tmp/native-version.yaml
image_digest=$(docker image inspect kfp-argo-demo:dev --format '{{.Id}}')
image="kfp-argo-demo:kfp-${image_digest#sha256:}"
kind load docker-image --name "$cluster" "$image" kfp-argo-ui:test kfp-apiserver:test
deploy_args=(--namespace "$namespace" --ui-image kfp-argo-ui:test --api-image kfp-apiserver:test)
uv run python samples/argo-native/deploy.py "${deploy_args[@]}" > /tmp/native-install.yaml
kubectl --context "$context" -n "$namespace" apply --server-side -f /tmp/native-install.yaml
for deployment in postgres minio workflow-controller argo-server kfp-argo-ui kfp-apiserver; do
  kubectl --context "$context" -n "$namespace" rollout status "deployment/$deployment" --timeout=180s
done
# Experiments, pipelines and versions are served by the aggregated API; the
# kube-apiserver marks it Available once it reaches the service over mTLS.
kubectl --context "$context" wait --for=condition=Available --timeout=120s apiservice/v1alpha1.pipelines.kubeflow.org
kubectl --context "$context" get --raw /apis/pipelines.kubeflow.org/v1alpha1 > /dev/null
forward() {
  if [[ -n "$forward_pid" ]]; then kill "$forward_pid" 2>/dev/null || true; wait "$forward_pid" 2>/dev/null || true; fi
  kubectl --context "$context" -n "$namespace" port-forward svc/kfp-argo-ui "$port:80" > /tmp/native-port-forward.log 2>&1 &
  forward_pid=$!
  for _ in $(seq 1 60); do
    kill -0 "$forward_pid"
    if grep -q 'Forwarding from 127.0.0.1:' /tmp/native-port-forward.log && curl -fsS "http://127.0.0.1:$port/argo.html" -o /dev/null; then return; fi
    sleep 1
  done
}
forward
# Argo Server itself, for the direct-Kubernetes client's archive reads.
argo_port=$((port + 1))
kubectl --context "$context" -n "$namespace" port-forward svc/argo-server "$argo_port:2746" > /tmp/native-argo-port-forward.log 2>&1 &
export ARGO_EDITOR_TOKEN ARGO_READER_TOKEN
ARGO_EDITOR_TOKEN=$(kubectl --context "$context" -n "$namespace" create token argo-ui-editor --duration=2h)
ARGO_READER_TOKEN=$(kubectl --context "$context" -n "$namespace" create token argo-ui-reader --duration=2h)
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
  printf '::add-mask::%s\n' "$ARGO_EDITOR_TOKEN" "$ARGO_READER_TOKEN"
fi
export ARGO_SERVER="127.0.0.1:$port" ARGO_UI_URL="http://127.0.0.1:$port" ARGO_BASE_HREF=/argo ARGO_HTTP1=true ARGO_SECURE=false
export ARGO_TOKEN="Bearer $ARGO_EDITOR_TOKEN"
export ARGO_CONTEXT="$context" ARGO_NAMESPACE="$namespace"
# The demo pipeline reaches the cluster the way every pipeline does: uploaded
# through the SDK into the aggregated API as a PipelineVersion.
export ARGO_VERSION_NAME
ARGO_VERSION_NAME=$(KFP_TEST_HOST="http://127.0.0.1:$port" KFP_TEST_NAMESPACE="$namespace" KFP_TEST_TOKEN="$ARGO_EDITOR_TOKEN" \
  uv run python samples/argo-native/upload_demo.py /tmp/native-version.yaml)
export PLAYWRIGHT_CHANNEL=${PLAYWRIGHT_CHANNEL:-chromium}
# KFP_TEST_ISTIO_ONLY=true skips the single-user and tenant suites to iterate on
# the mesh phase below; CI runs everything.
if [[ "${KFP_TEST_ISTIO_ONLY:-}" != "true" ]]; then
# The live suite, SDK end to end against this cluster: everything but cases that
# need hardware or credentials, in parallel, with the content-addressed demo
# image so pods carry this SDK instead of installing it.
KFP_TEST_HOST="http://127.0.0.1:$port" KFP_TEST_NAMESPACE="$namespace" KFP_TEST_TOKEN="$ARGO_EDITOR_TOKEN" \
  KFP_TEST_IMAGE="$image" KFP_TEST_CONTEXT="$context" KFP_TEST_ARGO_SERVER="https://127.0.0.1:$argo_port" \
  uv run python -m pytest test/e2e -m 'not prerequisite' -n "${KFP_TEST_WORKERS:-4}" --dist loadfile \
  -p no:randomly --e2e-output /tmp/kfp-e2e -q
# The live browser suite shares the cluster and its SDK-created fixtures, then
# the deployment acceptance test runs alone because it restarts services.
(cd frontend && npm run test:e2e)
node --test frontend/e2e/deployment.test.mjs
fi

# Multi-user mode on the same cluster: Argo runs cluster-wide, a tenant namespace
# is prepared, and the proxy authorizes the user named by the gateway header. The
# suite sets that header itself, as stock's multi-user tests do.
tenant=kfp-tenant-a
# --mlflow adds the tracking server here; the plugin is configured for the
# tenant only after the tenant journeys, so they run untracked like the
# single-user suite did, and test_plugins.py then proves stock's plugins_input.
uv run python samples/argo-native/deploy.py "${deploy_args[@]}" --auth-mode multi-user --mlflow > /tmp/native-multi-user.yaml
kubectl --context "$context" -n "$namespace" apply --server-side --force-conflicts -f /tmp/native-multi-user.yaml
for deployment in workflow-controller argo-server kfp-argo-ui mlflow kfp-apiserver; do
  kubectl --context "$context" -n "$namespace" rollout status "deployment/$deployment" --timeout=180s
done
if [[ "${KFP_TEST_ISTIO_ONLY:-}" != "true" ]]; then
kubectl --context "$context" create namespace "$tenant"
uv run python samples/argo-native/deploy.py --namespace "$namespace" --tenant "$tenant" | kubectl --context "$context" apply --server-side -f -
kubectl --context "$context" apply -f test/e2e/multi-user-roles.yaml
# The tenant keeps its own bucket: Argo's repository chain is the namespace
# storage policy, and runs there must land in it.
kubectl --context "$context" -n "$namespace" exec deploy/minio -- mkdir -p "/data/$tenant"
kubectl --context "$context" -n "$tenant" get configmap artifact-repositories -o json \
  | sed "s/bucket: argo-artifacts/bucket: $tenant/g" \
  | kubectl --context "$context" -n "$tenant" apply --server-side --force-conflicts -f -
forward
KFP_TEST_HOST="http://127.0.0.1:$port" KFP_TEST_NAMESPACE="$namespace" KFP_TEST_TOKEN=gateway KFP_TEST_TENANT="$tenant" \
  KFP_TEST_IMAGE="$image" \
  uv run python -m pytest test/e2e/test_multi_user.py -p no:randomly --e2e-output /tmp/kfp-e2e/multi-user -q
# The dashboard journeys, then the stock lifecycle and SDK round trips as a tenant editor.
ARGO_NAMESPACE="$tenant" ARGO_EDITOR_TOKEN=gateway KFP_TEST_USER=alice@example.com \
  node --test frontend/e2e/multi-user.test.mjs frontend/e2e/pipeline-lifecycle.test.mjs frontend/e2e/sdk-ui-interop.test.mjs
# Run plugins: configure MLflow for the tenant (its kfp-launcher ConfigMap) and
# track runs there as a tenant editor, reading MLflow back through a forward.
uv run python samples/argo-native/deploy.py --namespace "$namespace" --tenant "$tenant" --mlflow | kubectl --context "$context" apply --server-side -f -
mlflow_port=$((port + 2))
kubectl --context "$context" -n "$namespace" port-forward svc/mlflow "$mlflow_port:5000" > /tmp/native-mlflow-port-forward.log 2>&1 &
for _ in $(seq 1 30); do curl -fsS "http://127.0.0.1:$mlflow_port/health" -o /dev/null && break; sleep 1; done
KFP_TEST_HOST="http://127.0.0.1:$port" KFP_TEST_NAMESPACE="$namespace" KFP_TEST_TOKEN=gateway KFP_TEST_TENANT="$tenant" \
  KFP_TEST_USER=alice@example.com KFP_TEST_IMAGE="$image" KFP_TEST_MLFLOW="http://127.0.0.1:$mlflow_port" \
  uv run python -m pytest test/e2e/test_plugins.py -p no:randomly --e2e-output /tmp/kfp-e2e/plugins -q
fi

# Stock's multi-user legs ran behind Istio with the Kubeflow profile controller
# creating the tenant from a Profile, both installed from the community
# distribution at a pinned revision (stock's deploy-kfp.sh). KFP_TEST_ISTIO=true
# does the same here: the UI joins the mesh behind the Kubeflow gateway, a
# Profile's namespace gets the tenant bundle, the tenant suites run through the
# ingress gateway as the profile's owner, and a request that bypasses the
# gateway with a forged identity header is refused by the mesh.
if [[ "${KFP_TEST_ISTIO:-}" == "true" ]]; then
distribution=https://github.com/kubeflow/community-distribution
manifests_sha=2b97be072f7d8889a2404c00fcaac2027bdac17c
established() {
  for _ in $(seq 1 60); do
    if kubectl --context "$context" wait --for condition=established --timeout=5s "crd/$1" 2>/dev/null; then return; fi
    sleep 2
  done
  return 1
}
kubectl --context "$context" apply -k "$distribution/common/istio/istio-crds/base?ref=$manifests_sha"
established gateways.networking.istio.io
established authorizationpolicies.security.istio.io
kubectl --context "$context" apply -k "$distribution/common/istio/istio-namespace/base?ref=$manifests_sha"
# The install places mesh resources in the kubeflow namespace as well.
kubectl --context "$context" create namespace kubeflow --dry-run=client -o yaml | kubectl --context "$context" apply -f -
kubectl --context "$context" apply -k "$distribution/common/istio/istio-install/base?ref=$manifests_sha"
kubectl --context "$context" -n istio-system rollout status deployment/istiod --timeout=300s
kubectl --context "$context" -n istio-system rollout status deployment/istio-ingressgateway --timeout=300s
# Kubeflow's aggregating roles, the kubeflow-gateway, and the profile controller.
kubectl --context "$context" apply -k "$distribution/common/kubeflow-roles/base?ref=$manifests_sha"
kubectl --context "$context" apply -k "$distribution/common/istio/kubeflow-istio-resources/base?ref=$manifests_sha"
kubectl --context "$context" apply -k "$distribution/applications/dashboard/upstream/profile-controller/overlays/kubeflow?ref=$manifests_sha"
established profiles.kubeflow.org
for _ in $(seq 1 60); do
  if kubectl --context "$context" -n kubeflow wait --for=condition=Ready pods -l app.kubernetes.io/name=profile-controller --timeout=5s 2>/dev/null; then break; fi
  sleep 5
done
kubectl --context "$context" -n kubeflow get pods -l app.kubernetes.io/name=profile-controller
# metacontroller, which calls the tenant sync hook (stock vendored it under
# third-party/metacontroller and ran its profile controller through it).
metacontroller_version=v4.18.1
kubectl --context "$context" apply --server-side -k "https://github.com/metacontroller/metacontroller/manifests/production?ref=$metacontroller_version"
kubectl --context "$context" -n metacontroller rollout status statefulset/metacontroller --timeout=180s
# The UI behind the gateway, with a sidecar enforcing the ingress-only policy,
# and the tenant hook registered with metacontroller.
gateway=kubeflow/kubeflow-gateway
uv run python samples/argo-native/deploy.py "${deploy_args[@]}" --auth-mode multi-user --mlflow --istio-gateway "$gateway" --metacontroller > /tmp/native-istio.yaml
kubectl --context "$context" -n "$namespace" apply --server-side --force-conflicts -f /tmp/native-istio.yaml
for deployment in kfp-argo-ui kfp-apiserver; do
  kubectl --context "$context" -n "$namespace" rollout status "deployment/$deployment" --timeout=180s
done
kubectl --context "$context" wait --for=condition=Available --timeout=120s apiservice/v1alpha1.pipelines.kubeflow.org
# A Kubeflow Profile: the controller creates the namespace, labelled
# pipelines.kubeflow.org/enabled=true, and its owner's bindings; metacontroller
# then has the tenant hook populate the namespace with no step here (L17).
profile=kubeflow-user-example-com
owner=user@example.com
kubectl --context "$context" apply -f - <<MANIFEST
apiVersion: kubeflow.org/v1beta1
kind: Profile
metadata:
  name: $profile
spec:
  owner:
    kind: User
    name: $owner
MANIFEST
for _ in $(seq 1 60); do
  if kubectl --context "$context" -n "$profile" get rolebinding namespaceAdmin >/dev/null 2>&1; then break; fi
  sleep 5
done
kubectl --context "$context" -n "$profile" get rolebinding namespaceAdmin
# The hook's bundle arrives through metacontroller; the repository ConfigMap is
# the last item it emits.
for _ in $(seq 1 60); do
  if kubectl --context "$context" -n "$profile" get configmap/artifact-repositories serviceaccount/argo-workflow >/dev/null 2>&1; then break; fi
  sleep 2
done
kubectl --context "$context" -n "$profile" get configmap/artifact-repositories serviceaccount/argo-workflow secret/my-minio-cred rolebinding/kfp-cache configmap/kfp-launcher
kubectl --context "$context" -n "$profile" get configmap/artifact-repositories -o jsonpath='{.metadata.ownerReferences[0].kind}/{.metadata.ownerReferences[0].name}{"\n"}'
kubectl --context "$context" -n "$profile" apply -f - <<MANIFEST
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: bob-view
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: kubeflow-view
subjects:
  - kind: User
    name: bob@example.com
    apiGroup: rbac.authorization.k8s.io
MANIFEST
kubectl --context "$context" -n "$namespace" exec deploy/minio -- mkdir -p "/data/$profile"
kubectl --context "$context" -n "$profile" get configmap artifact-repositories -o json \
  | sed "s/bucket: argo-artifacts/bucket: $profile/g" \
  | kubectl --context "$context" -n "$profile" apply --server-side --force-conflicts -f -
# Through the ingress gateway, at the dashboard's /pipeline prefix.
gateway_port=$((port + 3))
kubectl --context "$context" -n istio-system port-forward svc/istio-ingressgateway "$gateway_port:80" > /tmp/native-gateway-port-forward.log 2>&1 &
for _ in $(seq 1 60); do
  if curl -fsS -H "kubeflow-userid: $owner" "http://127.0.0.1:$gateway_port/pipeline/argo.html" -o /dev/null; then break; fi
  sleep 2
done
KFP_TEST_HOST="http://127.0.0.1:$gateway_port/pipeline" KFP_TEST_NAMESPACE="$namespace" KFP_TEST_TOKEN=gateway \
  KFP_TEST_TENANT="$profile" KFP_TEST_EDITOR_USER="$owner" KFP_TEST_IMAGE="$image" \
  uv run python -m pytest test/e2e/test_multi_user.py -p no:randomly --e2e-output /tmp/kfp-e2e/istio -q
ARGO_UI_URL="http://127.0.0.1:$gateway_port/pipeline" ARGO_NAMESPACE="$profile" ARGO_EDITOR_TOKEN=gateway KFP_TEST_USER="$owner" \
  node --test frontend/e2e/multi-user.test.mjs
# Bypassing the gateway from inside the cluster with a forged header: the UI's
# sidecar admits only the ingress gateway's identity.
# Detached, then read by container name: an attached run can fall back to log
# streaming and print the status code twice.
kubectl --context "$context" -n "$profile" run forged-header --restart=Never --quiet \
  --image=curlimages/curl:8.14.1 -- -s -o /dev/null -w '%{http_code}' -H "kubeflow-userid: $owner" \
  "http://kfp-argo-ui.$namespace.svc.cluster.local/argo/api/v1/workflows/$profile"
for _ in $(seq 1 90); do
  if [[ -n "$(kubectl --context "$context" -n "$profile" get pod forged-header -o jsonpath='{.status.containerStatuses[?(@.name=="forged-header")].state.terminated.reason}' 2>/dev/null)" ]]; then break; fi
  sleep 2
done
forged=$(kubectl --context "$context" -n "$profile" logs forged-header -c forged-header)
kubectl --context "$context" -n "$profile" delete pod forged-header --wait=false >/dev/null
echo "forged header from inside the cluster: HTTP $forged"
[[ "$forged" == "403" ]]
fi
