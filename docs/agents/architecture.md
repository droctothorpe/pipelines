# Architecture

For SDK or UI changes, follow the compatibility target in
[SDK compatibility](../sdk-compatibility.md). Preserve public authoring/client
interfaces and default-on caching behind native adapters; only IR-specific
interfaces and local execution are excluded. The earlier bounded prototype is
not the acceptance standard for this work.

`GraphComponent` captures DSL tasks, groups and channels. The native compiler
lowers those objects to a WorkflowSpec, written as a WorkflowTemplate, Workflow or
CronWorkflow document (the package format). Argo owns execution, status, transfer,
cache and archive; the Python bridge runs inside each component container. The
static UI/proxy has no application database or backend.

Experiments, pipelines and pipeline versions are Kubernetes resources of the
aggregated API group `pipelines.kubeflow.org/v1alpha1`, served by
`samples/argo-native/apiserver/` (stdlib HTTP over DB-API: SQLite in tests,
PostgreSQL or MySQL in clusters, two tables beside Argo's archive) and registered
through an APIService. The kube-apiserver authenticates and authorizes with RBAC
and proxies over mTLS; the server checks the front-proxy client certificate and
stores objects. A `PipelineVersion.spec` is the compiled WorkflowSpec; runs and
CronWorkflows carry it inline, so no WorkflowTemplate object exists in a cluster
and etcd holds only live workflows, schedules and small ConfigMaps. A run's storage
state is the `pipelines.kubeflow.org/storage-state` label on its workflow, derived
as archived when its experiment is; a single run's label is written by the same
server (`RunStorageState`), which patches a live workflow and rewrites Argo's
archived row and labels table, the only writes it makes to Argo's tables.

The two protobuf bindings in `kfp.pipeline_spec` and `kfp.kubernetes` remain shared
authoring/configuration schemas. Component files are WorkflowTemplates:
`save_to_component_yaml` compiles the container with every input declared
(`compile_definition`), `ComponentSpec.from_workflow_template` rebuilds the
interface from the compiler's annotations, and the compiler's `inline` copies the
templates into the manifest that uses them, renumbered like a nested pipeline's,
applying pod-level task settings to a saved component's one container.
`dsl/component_definition.py` still serializes the PipelineSpec IR shape so IR
files from other sources load; it does not register tasks, compile pipeline IR or
contact a server.

Artifacts are key-only; Argo's namespace repository chain places them, the
submitter binds that bucket into the run, and the runtime checks the binding.
Root artifact inputs are bound by the submitter too (client `_root_artifacts.py`,
UI `NativeRootArtifacts.ts`): a run argument's URI becomes an Argo input artifact
plus the `kfp-uri-`/`kfp-meta-` parameters consumers already read.

Run listings page on Argo Server: `_listing.argo_run_query` turns stock's filter
and sort into a label selector and a direction when Argo can serve them
(experiment, pipeline version, storage state; `created_at` either way, the
oldest-first default read from the tail after a count), `_native._runs_from_argo`
and `NativeUi.listUiRunPage` fetch one page of the merged live/archived list by
offset, and `components/NativeTable.tsx`'s `PagedTable` renders it. Anything
else (display-name search, run state, other sorts, the archived view with an
archived experiment) falls back to the inventory walk. `useInventory` does not
load runs at all: the experiments list reads each experiment's newest runs as
one page per experiment (`recentExperimentRuns`), the artifacts page one page of
the 50 newest, and `getUiRun` one run from the live metadata index or the
archive by uid.

Tenant onboarding is stock's metacontroller pattern: `apiserver/tenants.py` is a
DecoratorController sync hook on namespaces labelled
`pipelines.kubeflow.org/enabled=true`, served on `kfp-apiserver`'s plain port and
registered by `deploy.py --metacontroller`; it copies the platform namespace's
workflow account, grants, artifact repository, credentials and `kfp-launcher`
into the namespace, and `deploy.py --tenant` emits the same bundle offline.

Run plugins follow the same shape and mirror stock's in-process handler
registry, bound where stock bound them: on the server, for every run. The
`kfp-apiserver` admission webhook (`apiserver/plugins.py`, registered by a
`MutatingWebhookConfiguration` for Workflow creation in namespaces labelled
`pipelines.kubeflow.org/enabled=true`, stock's label) binds every `plugins.<name>` block of
the namespace's `kfp-launcher` ConfigMap that has a registered submitter, honours
the submitter's `pipelines.kubeflow.org/plugins-input` annotation (stock's
`plugins_input`), and writes the `pipelines.kubeflow.org/plugins` annotation
(keyed by plugin name), two Argo workflow hooks and the two hook templates into
the Workflow before it is stored. The hook pods dispatch run start and end to
every handler in `dsl/argo_plugins.py` (`HANDLERS`, stdlib only, embedded in the
template command like the runtime); the compiled workflow-level pod patch turns
the annotation into `KFP_PLUGINS` env plus every plugin's credential env for
every pod; and the bridge dispatches task start and end. The SDK client and the
UI carry no plugin logic beyond the input annotation and reading
`plugins_output` back. A new plugin is a `Handler` subclass registered in the
runtime with a `Submitter` twin in the webhook.

The browser reads the aggregated API for experiments, pipelines and versions and
Argo resources for runs and schedules. Argo Server provides hydrated/offloaded status and
archive/artifact access. UID is run identity. Cache metadata retains the original
producer. Tokens stay in memory and namespace roles enforce permissions. In
multi-user mode the proxy authorizes the gateway-named user per request with a
SubjectAccessReview, the stock API server's model, and acts with its own account.

`test/native_cleanup_test.py` guards the retired-service boundary. The repo has no
Go execution backend, KFP controllers, legacy REST transports, or in-process
runners. A backwards-compatible `kfp.Client` facade over native APIs belongs in
the SDK; its presence is not a return of the old backend.
