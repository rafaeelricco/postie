# VPS CI setup

GitHub Actions routes Linux CI to the repository-scoped `r1cco-ci` label. The listener runs as `runner` inside the unprivileged `ci-postie-isolated` guest on r1cco.com. Register it with custom labels only. The guest has a private filesystem, workspace, caches and network namespace.

The guest can use all four VPS CPUs and has a 4 GiB memory limit. A host-managed job hook serializes heavy jobs across repositories and requires 6 GiB of free disk before admitting work. Include the shared lock wait in job timeouts. Where a job uses Docker, its rootless daemon and child containers share the guest resource limits. Inspect and clean up containers through that private daemon.

Require workflow approval for external contributors and keep fork code off this runner. Comment-triggered workflows must validate the contributor and PR source before executing code.

## Repository prerequisites and coverage

- Docker Compose is also required by `make integration` (Postgres, Kafka, and Debezium). Use one runner for this repository: the harness uses the fixed project `postie-integration` and ports 25432, 25433, 39092, and 28083. Configure the dedicated rootless daemon so all Compose port publications bind only to loopback, and verify that binding before activation. The workflow always removes that exact Compose project and its volumes after integration tests, including failures.
- Rootless Docker with Buildx, and an isolated builder capable of linux/amd64 and linux/arm64 builds. Provision any emulation administratively; do not give CI the production Docker socket.
- Existing GHCR publication and GitHub release behavior is preserved, but must be validated before activation without publishing a release as a test.

## Verification

Check the runner name in GitHub job details. Run the repository’s non-publishing checks, verify the required public endpoints and check the worker boundary from the job and from a child container wherever Docker is used.
