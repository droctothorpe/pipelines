# KFP versus Argo Workflows with Hera

Research checked 2026-11-12 against first-party documentation and this checkout. This compares KFP v2's open-source backend with Argo Workflows plus Hera, not the entire Kubeflow platform. Documentation tracks different release channels; confirm feature support against deployed versions.

## Summary

Hera substantially closes the Python-authoring gap. KFP's remaining differentiation is its integrated ML artifact, metadata, experiment, and caching model. Argo exposes a broader general-purpose orchestration surface directly. Most differences concern built-in semantics and integration effort, rather than whether a computation is possible.

The open-source KFP backend compiles pipeline IR to Argo Workflows. Hera emits Argo workflow definitions directly. KFP does not expose every underlying Argo feature through its DSL. See [KFP architecture](../agents/architecture.md), [pipeline IR](../concepts/ir-yaml.md), and [Hera README](https://github.com/argoproj-labs/hera).

## Shared capabilities

Both stacks support container tasks, DAG dependencies, fan-out, conditionals, retries, parameters, artifacts, scheduling, reusable definitions, and workflow visualization. Argo is not restricted to YAML authoring: Hera offers Python functions, script decorators, DAG construction, typed parameters, artifact annotations, and runner-based serialization, including Pydantic support. Some richer annotations require Hera's runner constructor and a suitable image; they are not features of basic inline scripts.

Sources: [Argo features](https://argo-workflows.readthedocs.io/en/latest/), [Hera script constructors](https://hera.readthedocs.io/en/stable/user-guides/script-constructors/), [Hera annotations](https://hera.readthedocs.io/en/stable/user-guides/script-annotations/), [KFP pipeline concepts](../concepts/pipeline.md).

## KFP additions

- ML-specific artifact contracts: Dataset, Model, Metrics, and classification metrics carry explicit schema identities and metadata. Argo artifacts and Hera's Python validation are useful, but do not themselves supply this shared ML domain model. [KFP artifacts](../user-guides/data-handling/artifacts.md)
- Automatic declared-input/output lineage across runs through ML Metadata, with artifact/execution lineage visualization. This does not automatically capture undeclared external reads, changes to mutable data, or all training provenance. [KFP metadata](../concepts/metadata.md)
- Experiments as run groupings, pipeline/run management, and ML artifact visualizations in one product. Argo supplies operational workflow views; an ML experiment and provenance product must be integrated separately. KFP experiments should not be confused with an adaptive hyperparameter optimizer. [Experiments](../concepts/experiment.md), [overview](../overview.md)
- Integrated component caching, enabled by default unless overridden, with backend-derived fingerprints. Argo also has caching: template memoization uses an explicitly supplied key and ConfigMap cache, optionally with maxAge. Neither guarantees correctness for mutable inputs or hidden dependencies. [KFP caching](../user-guides/core-functions/caching.md), [fingerprint implementation](../../backend/src/v2/cacheutils/cache.go), [Argo memoization](https://argo-workflows.readthedocs.io/en/latest/memoization/)
- Docker/subprocess local component and pipeline execution, with documented limitations. Hera's runner executes Python functions in Argo; this alone is not an equivalent local workflow engine. [KFP local execution](../user-guides/core-functions/execute-kfp-pipelines-locally.md), [Hera constructors](https://hera.readthedocs.io/en/stable/user-guides/script-constructors/)
- A pipeline IR consumed by KFP-compatible backends, including Vertex AI Pipelines. Portability is qualified: Kubernetes extensions, components, authentication, and backend-specific features may require adaptation. Hera targets Argo's API. [KFP overview](../overview.md), [Hera README](https://github.com/argoproj-labs/hera)

## Argo advantages

Argo directly exposes controller-level orchestration features which do not have a general, equivalent first-class KFP DSL surface:

- [Suspend/resume](https://argo-workflows.readthedocs.io/en/latest/walk-through/suspending/) for waiting and approval gates.
- [Mutexes and semaphores](https://argo-workflows.readthedocs.io/en/latest/synchronization/) for concurrency across workflows, beyond per-loop parallelism.
- [Resource templates](https://argo-workflows.readthedocs.io/en/latest/walk-through/kubernetes-resources/) to create/apply/patch/delete Kubernetes resources and wait on success/failure conditions.
- [Recursive workflow templates](https://argo-workflows.readthedocs.io/en/latest/walk-through/recursion/) and [daemon tasks](https://argo-workflows.readthedocs.io/en/latest/).

Hera makes this Argo surface available from Python, although exact convenience wrappers depend on SDK version. KFP components can call Kubernetes or external APIs to achieve many of the same effects; the delta is controller-native behavior versus an integration you maintain.

Argo is also the more direct fit for Workflow CRDs, WorkflowTemplates, and existing Kubernetes/GitOps operations. KFP adds an API/UI, persistence and metadata services, and execution machinery. The operational cost depends on deployment; this research did not benchmark performance or cluster scale.

## Training and distributed compute

Neither stack replaces a distributed training controller, GPU scheduler, gang scheduler, or admission/queueing system. Both can orchestrate external training jobs. Argo resource templates are a direct route to Kubernetes job/operator resources; KFP components and integrations can launch them and attach resulting models and metrics to pipeline metadata. Training operators and other Kubeflow products are not exclusive KFP capabilities merely because they share the Kubeflow name.

## Decision

Prefer KFP when automatically connected datasets, training executions, models, metrics, experiments, and reuse are requirements that the team does not want to assemble itself.

Prefer Argo plus Hera when general Kubernetes orchestration is central and the team already has, or intentionally chooses, separate experiment tracking and model/data provenance systems. Adding MLflow or another tracker narrows the gap, but workflow/task identity mapping, artifact lineage, cache semantics, UI navigation, and authorization still require integration.

The decisive example: both can preprocess, train, evaluate, and publish. KFP's additional value is recording and browsing which declared dataset artifact and parameters produced a model and evaluation, across runs, while reusing eligible work. Argo's additional value is direct control over the workflow machinery around that computation.
