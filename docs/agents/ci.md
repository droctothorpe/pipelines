# CI

`.github/workflows/ci.yml` checks Python 3.11/3.13, schema regeneration,
packaging, the frontend and offline viewer, and a real disposable Kind deployment
on stock's Kubernetes matrix (`kindest/node` v1.33.12, v1.34.8 and v1.36.1, passed to
`test/native-deployment.sh` as `KFP_TEST_K8S_VERSION`; keep the list in step with
stock's `e2e-test-frontend.yml` and `kfp-sdk-client-tests.yml`). A third leg runs the
newest Kubernetes on the previous Argo minor (`KFP_ARGO_VERSION`, read by `deploy.py`
and the CLI install step), as stock's end-to-end matrix did.
The newest-Kubernetes leg also sets `KFP_TEST_ISTIO=true`: after the single-user and
tenant suites it installs Istio and the Kubeflow profile controller from the community
distribution at the revision stock's CI pins, redeploys the UI behind the Kubeflow
gateway, installs metacontroller, creates a Profile, waits for the tenant hook to
populate its namespace and runs the multi-user suites through the ingress gateway,
as stock's multi-user legs did. `KFP_TEST_ISTIO_ONLY=true` skips the earlier suites to
iterate on that phase on a local Kind cluster.
The aggregate `ci-passed` job requires all native jobs to succeed. Backend/Go image
producers, old integration matrices, releases and merge-queue automation are
retired; external branch-protection rules are not changed by this code cleanup.

Security remains covered by CodeQL for Python/TypeScript and the checksum-pinned
OSV source/lockfile scan. Basic issue/contributor/approval automation remains;
it uses trusted workflow-source scripts and does not execute PR code with write
credentials. Preserve its trust boundaries when changing it.

Use immutable action revisions. Read the Node pin from `.nvmrc`; install the npm
version in `package.json`. Native deployment tests use an isolated Kind cluster,
namespace-scoped test tokens, persistent storage, and the repository's Argo pin.
Tokens must be masked before any GitHub log output. Deliberate failed component
cases are assertions, not jobs to retry into success.

Run `actionlint`, the retained SDK/frontend suites, and the actual deployment
acceptance before claiming workflow/deployment changes are verified.
