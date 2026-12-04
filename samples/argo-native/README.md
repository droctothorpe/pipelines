# Native Argo prototype

This fork captures the KFP Python DSL and compiles ordinary Argo resources. It does
not call the KFP IR builder on that path. Python components use a small bridge in
their own container; Argo schedules tasks, transfers artifacts, memoizes outputs
and records status. There are no KFP API, driver, scheduler or metadata services in
the deployment.

The UI retains KFP's sidebar, toolbars, tables, upload/run forms, selectors, graph,
artifact cards, inspector, timeline and log widgets. Its browser adapters talk to
Argo Server and Kubernetes, not recreated KFP endpoints.
It supports pipeline versions, experiments, submissions, schedules, live/archived
run details, typed artifacts, input lineage, selected-run metrics and run actions.

## Local deployment

The deployed target is Kubernetes context `orbstack`, namespace `kfp-argo`.
Use a disposable, single-user namespace. The upstream quick-start has development
object-store/database credentials; Argo's internal certificate is self-signed.
The UI requires a namespace-scoped token, but this is **not a production or
multi-tenant installation**; the Kubeflow platform layout is
[multi-user mode](#multi-user-mode-kubeflow-platform). Keep the port-forward on
loopback.

Requirements: OrbStack Kubernetes, Docker, kubectl, Argo CLI, uv, and the Node/npm
versions pinned in `frontend/.nvmrc` and `frontend/package.json`.

From the repository root:

```sh
orbctl start k8s
uv build --package kfp --wheel
docker build -f samples/argo-native/Dockerfile -t kfp-argo-demo:dev .

cd frontend
npm ci
npm run build
cd ..
docker build -f samples/argo-native/Dockerfile.ui -t kfp-argo-ui:dev .
docker build -f samples/argo-native/Dockerfile.api -t kfp-apiserver:dev .

uv run python samples/argo-native/deploy.py > /tmp/kfp-argo-deployment.yaml
kubectl --context orbstack -n kfp-argo apply --server-side -f /tmp/kfp-argo-deployment.yaml
kubectl --context orbstack -n kfp-argo rollout status deploy/postgres
kubectl --context orbstack -n kfp-argo rollout status deploy/minio
kubectl --context orbstack -n kfp-argo rollout status deploy/workflow-controller
kubectl --context orbstack -n kfp-argo rollout status deploy/argo-server
kubectl --context orbstack -n kfp-argo rollout status deploy/kfp-argo-ui
kubectl --context orbstack -n kfp-argo rollout status deploy/kfp-apiserver
kubectl --context orbstack wait --for=condition=Available apiservice/v1alpha1.pipelines.kubeflow.org
```

`deploy.py` uses `third_party/argo/VERSION` (verified with v4.1.6), PostgreSQL
archive/node-status offloading, and PVCs for SQL and object-store data. It configures
Argo **client** authentication, namespace-scoped editor/reader roles, a static
Nginx UI/proxy with no Kubernetes privileges of its own, and the
[aggregated pipelines API](#metadata-api) that keeps experiments, pipelines and
pipeline versions in the archive's database. No browser token is built
into the image, put in a URL, or stored in browser storage.

Keep this running:

```sh
kubectl --context orbstack -n kfp-argo port-forward svc/kfp-argo-ui 3003:80
```

Open <http://127.0.0.1:3003/argo.html?namespace=kfp-argo>. Generate a token for the
login field. On macOS, copy it without printing it:

```sh
kubectl --context orbstack -n kfp-argo create token argo-ui-editor --duration=2h | pbcopy
```

The SDK does not need this proxy. With a kubeconfig or in-cluster credentials it
talks to the Kubernetes API directly and reads the archive from Argo Server with
the same token:

```sh
kubectl --context orbstack -n kfp-argo port-forward svc/argo-server 2746:2746 &
ARGO_INSECURE_SKIP_VERIFY=true python -c "import kfp; print(kfp.Client(kube_context='orbstack', namespace='kfp-argo', argo_server='https://127.0.0.1:2746').list_runs().total_size)"
```

Inside a cluster `argo-server.<namespace>:2746` is the default; the Argo CLI's
`ARGO_SERVER`, `ARGO_SECURE`, `ARGO_BASE_HREF` and `ARGO_TOKEN` are honoured.
`kfp.Client(host=..., existing_token=...)` through the proxy remains for people
without a kubeconfig.

Use `argo-ui-reader` instead to test denied mutations. These are namespace roles,
not cluster-admin credentials. Tokens are cleared when the UI reloads. Restart a
port-forward after its target pod is replaced; a stale forward can keep its port
bound until its next request detects that the old pod is gone.

### Single-user mode (no login)

For a disposable local namespace, generate the deployment with
`--auth-mode single-user` instead:

```sh
uv run python samples/argo-native/deploy.py --auth-mode single-user > /tmp/kfp-argo-deployment.yaml
kubectl --context orbstack -n kfp-argo apply --server-side -f /tmp/kfp-argo-deployment.yaml
kubectl --context orbstack -n kfp-argo rollout status deploy/kfp-argo-ui
```

This is the counterpart of stock KFP's standalone (non multi-user) deployment. The
proxy is bound to the `argo-ui-read` and `argo-ui-edit` roles, authenticates every
`/argo/` and `/kubernetes/` request with its own projected service-account token
(read per request, so rotation needs no restart), ignores any browser
`Authorization` header, and publishes `{"authMode":"single-user","namespace":"kfp-argo"}`
at `/config.json`. The UI reads that endpoint on load, skips the token dialog and
defaults to that namespace, so <http://127.0.0.1:3003/> works without a
`?namespace=` query (an explicit `?namespace=` still wins). The deployment smoke
test and its denied-mutation checks need the default `token` mode.
Do not use single-user mode on a shared cluster: anyone who can reach the
port-forward has editor rights in the namespace.

### Multi-user mode (Kubeflow platform)

`--auth-mode multi-user` is the counterpart of stock KFP's multi-user installation
and is meant to sit behind Kubeflow's authenticating gateway (Istio ingress with
oauth2-proxy, or any front proxy that puts the logged-in user in a header).

```sh
uv run python samples/argo-native/deploy.py --auth-mode multi-user \
  --istio-gateway kubeflow/kubeflow-gateway > /tmp/kfp-argo-deployment.yaml
kubectl --context orbstack -n kfp-argo apply --server-side -f /tmp/kfp-argo-deployment.yaml
# Each namespace that runs pipelines (a Kubeflow profile) gets the tenant bundle.
uv run python samples/argo-native/deploy.py --tenant team-a | kubectl --context orbstack apply --server-side -f -
```

What changes:

- The workflow controller and Argo Server run cluster-wide (no `--namespaced`).
- The proxy trusts the identity header the gateway sets (`--userid-header`,
  default `kubeflow-userid`; `--userid-prefix` strips a prefix, as stock's
  `KUBEFLOW_USERID_PREFIX` does). For every `/argo/` and `/kubernetes/` request it
  maps the path to the Kubernetes resource it reaches, asks the API server with a
  SubjectAccessReview whether that user may do that in that namespace, and only
  then forwards the request with its own cluster-scoped service account. This is
  the stock API server's model. Requests without the header get 401; cluster-wide
  listings, other namespaces and paths the UI and SDK never use get 403. Archived
  runs addressed by uid are checked against the namespace the archive recorded.
- People get rights through the aggregated `kfp-native-edit` and `kfp-native-view`
  ClusterRoles, labelled for Kubeflow's `kubeflow-edit`/`kubeflow-view`, so a
  profile's owners and contributors can use pipelines in their namespace with no
  extra binding. Stock's `kubeflow-pipelines-edit` already grants the same Argo
  resources.
- Tenant namespaces are onboarded as stock's `pipelines-profile-controller` did
  it: `--metacontroller` registers a metacontroller `DecoratorController` whose
  sync hook is `kfp-apiserver`'s plain-HTTP port, and every namespace labelled
  `pipelines.kubeflow.org/enabled=true` (the label Kubeflow's profile controller
  gives profile namespaces) receives, copied from the platform namespace, the
  `argo-workflow` account, cache state, template-offload rights, the artifact
  repository ConfigMap, the object-store credentials and the `kfp-launcher`
  plugin configuration. metacontroller must be installed
  (`kubectl apply --server-side -k https://github.com/metacontroller/metacontroller/manifests/production?ref=v4.18.1`);
  a NetworkPolicy admits only its pods to the hook port where the network plugin
  enforces policies. A tenant's edit to its `artifact-repositories` ConfigMap
  (its bucket) is kept. Without metacontroller, `--tenant NAME` emits the same
  bundle offline to apply by hand.
- `--istio-gateway NAMESPACE/NAME` adds the VirtualService that serves the UI at
  `/pipeline` (the path the central dashboard links to) and an AuthorizationPolicy
  admitting only the ingress gateway (`--ingress-principal`), so nobody inside the
  mesh can forge the header. The UI pod is labelled for sidecar injection so the
  policy applies without labelling the namespace; pipeline pods opt out of
  injection, as stock's did. Kubeflow's default dashboard links (`/pipeline/#/pipelines`,
  `#/experiments`, `#/runs`, `#/recurringruns`, `#/artifacts`) work unchanged.
- The UI takes its namespace from the central dashboard's namespace selector
  (the `iframe-connected`/`namespace-selected` protocol of the dashboard's client
  library) and hides its own side navigation when embedded. Opened directly, it
  asks for a namespace, and `?namespace=` still wins.
- The SDK can go through the same gateway, `kfp.Client(host='https://<kubeflow>/pipeline',
  existing_token=<token the gateway accepts>)`; with Kubeflow's machine-to-machine
  setup a Kubernetes service-account token works and the user becomes
  `system:serviceaccount:<ns>:<name>`. From a notebook the gateway is unnecessary:
  the pod's service account reaches the Kubernetes API directly and Argo Server
  for the archive, with `ARGO_SERVER=argo-server.<platform namespace>:2746`
  since Argo runs outside the profile namespace.

The proxy publishes `{"authMode":"multi-user","namespace":""}` at `/config.json`.
`test/e2e/test_multi_user.py` and `frontend/e2e/multi-user.test.mjs` exercise this
mode on every PR against a tenant namespace, setting the identity header directly
in place of a gateway; `test/e2e/multi-user-roles.yaml` stands in for the profile
controller's bindings.

## Metadata API

Experiments, pipelines and pipeline versions are not etcd objects. They are
served by `kfp-apiserver` (`samples/argo-native/apiserver/`), a small Python
server registered with the kube-apiserver as the aggregated API group
`pipelines.kubeflow.org/v1alpha1` (resources `experiments`, `pipelines`,
`pipelineversions`), and stored in two SQL tables (`kfp_objects`, `kfp_labels`)
in the same database as Argo's archive. To clients it is Kubernetes: the SDK and
the UI address `/apis/pipelines.kubeflow.org/v1alpha1/namespaces/<ns>/...` with
their Kubernetes credentials, `kubectl get experiments -n <ns>` works, and the
`argo-ui-read`/`argo-ui-edit` roles (and the aggregated Kubeflow roles) grant the
new resources. The kube-apiserver authenticates and authorizes every request with
RBAC before proxying it over mTLS; the server verifies the aggregator's front-proxy
client certificate (read from `extension-apiserver-authentication` in kube-system)
and stores objects. Label selectors, `limit`/`continue` paging, optimistic
`resourceVersion` updates, JSON/merge patches and UID-preconditioned deletes work;
`watch` is refused (list and poll). `--api-database-url` points the server at a
PostgreSQL or MySQL database (default: the quick-start PostgreSQL through the
`argo-postgres-config` Secret); SQLite serves tests. The server holds one
connection and reconnects when the database restarts, so a database rollout
costs at most the request that found the connection gone.

Run listings are paged by Argo Server, not by the client. The SDK's `list_runs`
and the UI's runs pages ask the merged live/archived list for one page by label
selector (experiment, pipeline version, storage state) and offset, so a
namespace with tens of thousands of archived runs costs a page per request;
stock's default oldest-first order is read from the tail after one count. Argo
orders live workflows before archived rows, each newest first. A display-name
search, a run-state filter, a sort by another column, and the archived view
while an experiment is archived still read the whole inventory, as does a
client talking to Kubernetes directly. The UI's experiments list asks for one
page per experiment for its "Last 5 runs" column, and the artifacts page for
one page of the 50 newest runs; no page loads the whole run list when it opens.
`test/scale/` seeds an archive and measures both clients.

A `PipelineVersion`'s `spec` is the compiled Argo WorkflowSpec itself. Runs and
CronWorkflows are submitted with that spec inline, so no WorkflowTemplate object
exists anywhere and nothing durable lives in etcd: live Workflows, CronWorkflows
and the small per-namespace ConfigMaps (cache, launcher, schedule limits) are the
working set, Argo's archive and these tables are the record.

The same server is the deployment's admission webhook for Workflows: the
`MutatingWebhookConfiguration` `kfp-apiserver-<ns>` sends every Workflow created
in a namespace labelled `pipelines.kubeflow.org/enabled=true` (stock's label: the
platform namespace, every `--tenant` and every Kubeflow profile namespace) to
`/webhooks/workflows`, where the namespace's
[run plugins](#run-plugins) are bound into it before it is stored. The webhook
reads one ConfigMap and the request; it needs the server to be up to admit a
Workflow (`failurePolicy: Fail`), so a stopped `kfp-apiserver` stops run
creation in those namespaces until it is back.

A run's storage state is the `pipelines.kubeflow.org/storage-state` label on its
workflow, so Argo Server's archive filters it in SQL. A run is archived when that
label says so or when its experiment is archived; archiving an experiment writes
one object and suspends its schedules, however many runs it has, and restoring it
shows its runs again. Archiving a single run posts a `RunStorageState` to the
same API: the server patches the workflow if it is still in etcd (and asks the
controller to re-archive it) and rewrites the label in Argo's archived row and
labels table otherwise, the only writes it makes to Argo's tables.

## Artifact storage

Compiled packages name no bucket. Each output artifact carries only a key, and
Argo places it in the artifact repository it resolves for the run's namespace:
the `artifact-repositories` ConfigMap's annotated default entry, else the
controller's default. That is the namespace storage policy stock KFP kept in
its `kfp-launcher` ConfigMap, expressed through Argo's own chain, and it is what
`deploy.py --tenant` writes for each namespace. Change a tenant's bucket by
editing that ConfigMap; nothing is recompiled.

When a run is submitted, the SDK client or the UI reads that ConfigMap and binds
the repository's bucket into the run, so the URIs the run records are where Argo
writes. An explicit `pipeline_root` (`@dsl.pipeline(pipeline_root=...)`,
`Compiler(artifact_repository=...)`, `create_run(..., pipeline_root=...)` or the
run form) must name a bucket one of the namespace's entries serves; the run then
selects that entry with `artifactRepositoryRef`, and the path part of the root
becomes the key prefix. A bucket nothing serves is refused before anything is
created, with the served buckets listed. Inside the pod the runtime compares the
bound bucket with the repository Argo staged and fails loudly on a mismatch, so
a package submitted by hand with a stale root cannot record URIs that point
nowhere.

## Run plugins

Stock's run plugins (`plugins_input` on run creation) are an in-process
registry of handlers compiled into stock's API server, driver and launcher;
MLflow is the only handler stock ships. The native stack mirrors that: the
runtime handlers are registered in `kfp/dsl/argo_plugins.py` (`HANDLERS`), each
with a submission twin (`SUBMITTERS`) in the deployment's admission webhook,
`samples/argo-native/apiserver/plugins.py`, and the MLflow handler is the one
shipped. A plugin is enabled for a namespace by a `plugins.<name>` key in its
`kfp-launcher` ConfigMap, the same place stock's multi-user deployments
configured them; a key whose name has no registered handler makes the webhook
refuse every run in the namespace, as it refuses `plugins_input` for one. The
native stack has no API-server `config.json` to fall back on, so the MLflow
`endpoint` is required here:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: kfp-launcher
  namespace: team-a
data:
  plugins.mlflow: |
    {
      "endpoint": "http://mlflow.mlflow:5000",
      "timeout": "30s",
      "settings": {
        "authType": "none",
        "injectUserEnvVars": true,
        "defaultExperimentName": "KFP-Default"
      }
    }
```

The MLflow settings are stock's (`authType` `kubernetes`, `bearer`, `basic-auth`
or `none`; `credentialSecretRef` keys read from the fixed
`kfp-mlflow-credentials` Secret; `workspacesEnabled`, `experimentDescription`,
`kfpBaseURL`, `kfpRunURLPathTemplate`, `mlflowBaseURL`, `mlflowUIPathPrefix`,
`injectUserEnvVars`). Once a block exists every run in the namespace uses that
plugin unless its `plugins_input` says `{"<name>": {"disabled": true}}`; for
MLflow, `experiment_name` and `experiment_id` override the default experiment
per run. `deploy.py --mlflow` adds a tracking server and this ConfigMap to a
deployment, which is what CI uses.

What runs where: stock bound plugins in its API server, which every run went
through; natively every Workflow created in a pipelines namespace goes through
the `kfp-apiserver` admission webhook instead, whoever creates it (the SDK, the
UI, `argo submit`, `kubectl create`, the controller for a CronWorkflow). The
submitter only records `plugins_input`, when given, in the
`pipelines.kubeflow.org/plugins-input` annotation. The webhook resolves the
ConfigMap, binds every configured plugin in name order and writes the
`pipelines.kubeflow.org/plugins` annotation (bound blocks keyed by plugin name),
two Argo workflow hooks and the two hook templates into the stored Workflow; a
namespace with no plugins configured gets its Workflows back untouched. A start
pod dispatches run start to every bound handler and writes the `plugins_output`
map (a plugin that fails is `PLUGIN_FAILED` with its message and the run
proceeds, as stock's run creation continued past a failing plugin), and an exit
pod dispatches run end with the workflow's status. Every pod receives the configuration and the
plugins' credential env through the compiled pod patch, and the embedded bridge
dispatches task start and end around each Python component; for MLflow that is
a nested run per task, `MLFLOW_RUN_ID`, `MLFLOW_TRACKING_URI` and
`MLFLOW_EXPERIMENT_ID` injected into user code when `injectUserEnvVars` is set,
and the task's inputs, scalar metrics and status recorded, as stock's launcher
did. Hook pods are not pipeline tasks; run listings and the graph leave them
out. Adding a handler changes the runtime blob, so every cache identity moves
with it (as with any runtime change). A package compiled before the pod patch
existed is admitted with a warning (its tasks run untracked until recompiled);
a Workflow using `workflowTemplateRef` in a namespace with plugins is refused,
since the hook templates are inlined. See `docs/compatibility.md` (C57 and its
L rows) for what differs from stock.

## Compile and submit

`components.py` is the dataset → model → metrics example. The ordinary
`compiler.Compiler().compile(...)` entrypoint defaults to a content-addressed
`WorkflowTemplate`; `resource_kind='Workflow'` creates a standalone run and
`resource_kind='CronWorkflow', schedule='0 9 * * *'` creates a suspended schedule.

For the local example, compile and upload through the SDK (the file is the
package format; the cluster never holds a WorkflowTemplate):

```sh
uv run python samples/argo-native/compile_demo.py --output /tmp/native-pipeline.yaml
KFP_TEST_HOST=http://127.0.0.1:3003 KFP_TEST_NAMESPACE=kfp-argo \
  KFP_TEST_TOKEN="$(kubectl --context orbstack -n kfp-argo create token argo-ui-editor --duration=2h)" \
  uv run python samples/argo-native/upload_demo.py /tmp/native-pipeline.yaml
kubectl --context orbstack -n kfp-argo get pipelines,pipelineversions
```

The helper verifies the Docker image ID and creates a `kfp-<sha256>` image tag,
refusing to overwrite a conflicting snapshot. `Compiler(image_digests={...})`
uses that content-named local reference, so later rebuilds of `:dev` do not change
an existing version's image. For registry images, use an actual immutable digest
in `base_image`. Kubernetes does not itself enforce tag immutability; do not
mutate content-named images outside this convention.

Use **Pipelines → Upload pipeline** to upload a compiled WorkflowTemplate YAML
file; it becomes a `Pipeline` and a `PipelineVersion` in the metadata API. Expand
a pipeline row or use its graph's **Show Summary** card to select a
version. **Create run** opens the normal run form with parameters, an experiment
selector and one-off/recurring choices. Recurring runs create CronWorkflows that
start enabled; their details page disables and re-enables them. Experiments are
`Experiment` objects, and run membership is a label rather than an owner reference.

**Runs → Active / Archived** separates runs whose storage-state label (or
experiment) says archived from the rest, whether the workflow is still in etcd or
only in Argo's archive. **Archive** writes that label through the metadata API;
artifacts and logs remain accessible by UID. **Restore** returns an archived run
to the active list unless its experiment is archived; experiments archive and
restore as a unit (A16). Namespace metadata transfer is unavailable.

A compiled WorkflowTemplate is also a component. `components.load_component_from_file`
(or `_text`/`_url`) accepts the file `compile` wrote for a component or a whole
pipeline and returns a component with its parameters and outputs; using it in
another pipeline inlines its templates, so the result is what compiling around
the Python source gives. `save_to_component_yaml`, `output_component_file` and
`kfp component build` write the same format with every input declared, so a saved
component is a single-step component again: resources, env, Kubernetes settings,
retries and caching apply to its pod. A saved pipeline behaves as a nested
pipeline: its tasks' pod settings are fixed, and setting them on the loaded task
is an error. Root artifact inputs are not part of a saved pipeline's interface,
and a pipeline compiled with a workspace has to be reused from its Python source.
PipelineSpec IR component files from other sources still load.

The CLI also supports native output:

```sh
uv run kfp dsl compile --py samples/argo-native/components.py \
  --output /tmp/uncached-run.yaml --resource-kind Workflow \
  --namespace kfp-argo --disable-caching
uv run kfp visualize samples/argo-native/components.py --format both -o /tmp/pipeline.html
```

Python previews disable caching while projecting the graph, so they do not need
registry access or deployment image identities. They do not submit a run. Native
HTML exports retain nested graph expansion, artifact cards and the JSON inspector.

### Argo CLI with offloaded status

Use Argo Server rather than direct Kubernetes mode to inspect offloaded nodes:

```sh
export ARGO_SERVER=127.0.0.1:3003
export ARGO_BASE_HREF=/argo
export ARGO_HTTP1=true
export ARGO_SECURE=false
export ARGO_TOKEN="Bearer $(kubectl --context orbstack -n kfp-argo create token argo-ui-editor --duration=2h)"
argo list -n kfp-argo
kubectl --context orbstack -n kfp-argo get pipelineversions
argo submit -n kfp-argo /tmp/uncached-run.yaml --watch  # a resource_kind='Workflow' package
```

Direct `kubectl` remains useful for resources, but its raw Workflow status need not
contain nodes. The deployment deliberately enables node-status offloading to test
this boundary.

### Root artifact inputs

A pipeline whose signature takes an artifact (`def pipeline(model: Input[Model])`)
is bound at submission, which stock could not do: pass the artifact's URI with
the run arguments (`arguments={'model': 's3://bucket/models/v1.bin'}` in the
client, the `model (artifact URI)` field in the UI run form, for runs and
recurring runs). An object in the run's artifact repository binds as a key
against that repository and an `http(s)` URL as an HTTP source; argoexec stages
it into every consuming pod and the component reads it like any task-produced
artifact. A URI in another bucket is refused; copy the object or use a URL. An
optional root artifact may stay unbound and the component receives `None`; a
required one left unbound is refused before anything is submitted. Root
artifact lists cannot be bound.

## Runtime and cache contract

`--argo_input` is static `kfp-argo/v1` port configuration. Argo supplies parameter
values separately with `--argo_parameters '{{inputs.parameters}}'`; artifact-list
consumers use a native raw input file to avoid process-argument size limits. User
strings cannot alter the static contract. The embedded bridge invokes KFP's Python
`Executor` against staged paths, including ordinary upstream SDK installations, and
writes scalar outputs and metadata files for Argo to capture.

Artifact payloads have actual S3 identities containing the workflow UID and pod
name. Full Python metadata and task summaries are Argo artifacts, with distinct
local paths and S3 keys. Only small producer/type/URI identities are put in workflow
parameters. A 100 KB metadata test verifies that downstream Python receives the
whole metadata object without putting it in workflow parameters. Native container
components can supply a small static metadata companion inline; missing required
Python metadata fails instead of inventing empty metadata.

Automatic cache keys include pipeline/component identity, execution configuration,
resolved parameter strings and artifact identities. Caching is enabled by default;
ordinary image tags, runtime installations and external Kubernetes settings are
accepted. Version mutable dependencies or explicitly disable caching when freshness
matters. Custom keys intentionally override automatic input identity. There is no
arbitrary one-hour expiry; cached metadata retains its original producer, and cached
artifact data must remain available.

Python artifact-list consumers add a staging init-container, not another pod. It
uses Argo's installed downloader and receives repository Secret mounts separately
from the user container. SDK/UI submission binds namespace repository configuration
without reading Secret values or altering stored versions. Large-template offload
requires the controller's ConfigMap-create Role; component service accounts remain
unchanged. See [SDK compatibility](../../docs/sdk-compatibility.md) for staging
coverage and remaining provider/runtime limits.

## Verification

Run the full retained Python suite on both supported versions:

```sh
uv run --frozen --extra test python -m pytest -q sdk/python/kfp test
# Repeat with: uv run --python 3.11 --isolated --frozen --extra test python -m pytest ...
```

`bash test/native-deployment.sh` performs the complete build/deploy/acceptance flow
in a new disposable Kind cluster: it deploys, runs the live suite under `test/e2e/`
in parallel (everything but prerequisite cases), then the browser acceptance test. It does not operate on
the existing OrbStack stack.

Against this OrbStack stack, run the live suite directly through the UI port-forward
(see [testing](../../docs/agents/testing.md) for tiers and settings):

```sh
export KFP_TEST_HOST=http://127.0.0.1:3003 KFP_TEST_NAMESPACE=kfp-argo
export KFP_TEST_TOKEN="$(kubectl --context orbstack -n kfp-argo create token argo-ui-editor --duration=2h)"
KFP_TEST_IMAGE=kfp-argo-demo:dev uv run python -m pytest test/e2e -m smoke -p no:randomly
```

`test_control_flow.py` carries the nine control-flow cases that used to be a separate
corpus: nested DAGs, both conditional branches, bounded loops and integer collection,
failed loop iterations, successful/failing bodies and failing cleanup, a native
container artifact crossing a nested pipeline boundary, large metadata transfer, and
actual retry attempts with pod resource requests/limits. Deliberate failures are
asserted, not retried into success.

For the deployed browser test, supply an uploaded `PipelineVersion` object name as the base.
It creates a new version with isolated cache keys rather than clearing existing
cache data:

```sh
cd frontend
ARGO_EDITOR_TOKEN="$(kubectl --context orbstack -n kfp-argo create token argo-ui-editor --duration=2h)" \
ARGO_READER_TOKEN="$(kubectl --context orbstack -n kfp-argo create token argo-ui-reader --duration=2h)" \
ARGO_VERSION_NAME=YOUR_COMPILED_WORKFLOW_TEMPLATE \
npm run test:e2e && node --test e2e/deployment.test.mjs
```

This uses a fresh headless Chrome context and real APIs. It verifies UI upload and
submission, image identity, three task pods followed by two on cache reuse, both
scores, artifact download, logs, offloaded status, a native approval gate, denied
Kubernetes/Argo mutations, CronWorkflow persistence and CLI changes, archive access
after the UI's Archive action, non-cascading experiment deletion through Kubernetes,
and SQL/object-store data after a full stack restart. It leaves its named test
resources for inspection.

Argo 4.1.6 can retain a closed SQL session after PostgreSQL restarts. If archive
requests report `session proxy is closed`, recover the stateless services:

```sh
kubectl --context orbstack -n kfp-argo rollout restart deployment/argo-server deployment/workflow-controller
kubectl --context orbstack -n kfp-argo rollout status deployment/argo-server
kubectl --context orbstack -n kfp-argo rollout status deployment/workflow-controller
```

This does not delete Workflows, SQL rows, artifacts or PVCs. The persistence test
performs this recovery explicitly; automatic database reconnection and HA are
not established.

Evidence is written to `/tmp/kfp-argo-deployment-evidence.json` and screenshots to
`/tmp/kfp-argo-{deployed-runs,denied,archived}.png`. Do not publish tokens or raw
browser traces containing authorization headers.

## Scope and remaining compatibility limits

Compatibility implementation is still in progress. Native importers, scalar/artifact
OneOf, Python and explicit-command container artifact-list consumers, typed container
outputs, nullable parameters, explicit-spec workspaces, TaskConfig projection and
native Kubernetes settings now have execution evidence. Remaining gaps include root
artifact arguments, workspace deployment defaults/importer downloads, entrypoint-only
list consumers, artifact-list iteration, some continuation/nested-setting combinations
and unverified Kubernetes/cloud extensions. Task-final-status verification covers success and failure, not every
legacy cancellation/error-code semantic. The embedded bridge preserves ordinary
component images and has been tested with unmodified PyPI KFP 2.17.0.

The [working inventory](../../docs/compatibility.md) distinguishes accepted changes,
implemented behavior, unfinished adapters and unverified deployment prerequisites;
none of those test results establish complete upstream SDK/UI compatibility.

The KFP backend, REST clients, old pipeline IR compiler, Node server and their
integration/serialization tests have been retired. Stock presentation components
are retained with native data adapters; the stripped-down prototype pages are removed. The full retained SDK and native
UI suites are the validation target; retired APIs are not silently emulated. A small
container-definition serializer and shared authoring/configuration schemas remain
for SDK loading and image building. The Docker Python dependency is used for image
building. See [the stock-KFP feature gap inventory](../../docs/compatibility.md).

Artifact visualizations follow the v2 artifact types (Dataset and Model previews,
Metrics, ClassificationMetrics, Markdown and sandboxed HTML). A legacy
`mlpipeline-ui-metadata` output artifact is also routed the stock way: its `outputs`
entries render as table, confusion matrix, ROC, Markdown or sandboxed web-app viewers.
Entry sources must be `inline` or the URI of a sibling output artifact of the same task,
since the UI reads artifacts through Argo Server rather than the object store directly.
TensorBoard entries show the log directory; no viewer pods are launched.

Resource discovery follows native continuation tokens; runs are paged by Argo
Server, and the other tables search, sort and page their inventory in the browser. The global artifact
list covers the 50 most recent runs, with an explicit truncation notice, and
comparison is limited to five selected runs. Lineage is derived from declared task
inputs/outputs and producer metadata. There is no global artifact index, migration service, new
application backend or custom controller. The handwritten workflow remains a
runtime-contract fixture. The obsolete Stage A installer is removed; `deploy.py`
is the only deployment generator, and unused upstream demo services are filtered out.

<details>
<summary>Failure fixes and architecture evidence</summary>

- The interrupted Stage A setup used a retired MinIO image and lacked scoped cache
  update permission. The obsolete installer is now retired; the current deployment
  and its tests use the repository Argo pin and scoped cache permissions.
- Exit-handler verification caught successful cleanup masking a failed body. Both
  `body` and `exit` are now explicit Argo DAG targets, with failure-aware dependency
  expressions. No extra control pod is introduced.
- Argo 4 rejects the old singular `spec.schedule`; SDK/UI now emit `spec.schedules`.
- The retry test caught Argo rejecting the string factor `2.0`. Integral factors
  are now normalized to integer strings, duration aliases use the SDK's existing
  normalizer, and unsupported fractional factors fail compilation.
- Read-only log access also requires pod-watch permission; mutations remain denied.
- Argo 4 includes persisted SQL rows in its workflow list. The browser recognizes
  them and retrieves artifacts/logs by archive UID, including after CR deletion.
- Regression tests cover parameter types/non-finite JSON, malformed metadata,
  same-name replacement checks, metadata path/key collisions, large metadata,
  mutable cache inputs and rejection of unresolved dynamic execution settings.

```mermaid
flowchart LR
  subgraph Before[Before: KFP backend execution]
    DSL1[KFP Python] --> IR[PipelineSpec IR]
    IR --> API[KFP API / run database]
    API --> Drivers[KFP drivers and launcher]
    Drivers --> Pods1[Component pods]
  end
  subgraph After[After: native prototype]
    DSL2[KFP Python] --> Capture[Captured tasks / groups / channels]
    Capture --> Native[Compiled WorkflowSpec package]
    Native --> API[Aggregated pipelines API: experiments, pipelines, versions in SQL]
    API --> Argo[Argo workflow-controller: Workflow / CronWorkflow with the spec inline]
    Argo --> Pods2[Component pods + ordinary Argo executor]
    Argo --> Cache[ConfigMap memoization]
    Argo --> SQL[Argo archive / offloaded status]
    Pods2 --> Store[Argo artifact repository]
    UI[KFP widgets + browser adapters] --> Server[Argo Server]
    UI --> Kube[Kubernetes API]
    Server --> SQL
    Server --> Store
  end
```

</details>
