# Architecture

For SDK or UI changes, follow the compatibility target in
[SDK compatibility](../sdk-compatibility.md). Preserve public authoring/client
interfaces and default-on caching behind native adapters; only IR-specific
interfaces and local execution are excluded. The earlier bounded prototype is
not the acceptance standard for this work.

`GraphComponent` captures DSL tasks, groups and channels. The native compiler
lowers those objects to WorkflowTemplates, Workflows and CronWorkflows. Argo owns
execution, status, transfer, cache and archive; the Python bridge runs inside each
component container. The static UI/proxy has no application database or backend.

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

Run plugins follow the same shape: the submitter (client or UI) resolves
`plugins.mlflow` from the namespace's `kfp-launcher` ConfigMap into the
`pipelines.kubeflow.org/plugins` annotation and two Argo workflow hooks; the
hooks run the shared `kfp-plugins` WorkflowTemplate the deployment installs; the
compiled workflow-level pod patch turns the annotation into `KFP_PLUGINS` env for
every pod; and the bridge does the per-task MLflow work (`dsl/argo_plugins.py`,
stdlib only, embedded like the runtime).

The browser reads Kubernetes ConfigMaps for experiments and Argo resources for
versions, runs and schedules. Argo Server provides hydrated/offloaded status and
archive/artifact access. UID is run identity. Cache metadata retains the original
producer. Tokens stay in memory and namespace roles enforce permissions. In
multi-user mode the proxy authorizes the gateway-named user per request with a
SubjectAccessReview, the stock API server's model, and acts with its own account.

`test/native_cleanup_test.py` guards the retired-service boundary. The repo has no
Go execution backend, KFP controllers, legacy REST transports, or in-process
runners. A backwards-compatible `kfp.Client` facade over native APIs belongs in
the SDK; its presence is not a return of the old backend.
