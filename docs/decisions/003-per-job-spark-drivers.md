# ADR 003: Per-job Spark drivers in local mode over a shared standalone cluster

## Status
Accepted (supersedes the Spark-cluster assumption in ADR 001's consequences)

## Context
The first cut of the local stack ran a Spark standalone cluster (master + worker)
built from a **sibling project's image** (`data-platform/spark:latest`). That
image does not exist on a clean clone of *this* repo, so `make up` could not
start the streaming layer — the pipeline was not self-contained. We also run
three independent long-lived streaming applications (trip aggregation, anomaly
detection, anomaly sink), each with its own lifecycle.

## Decision
Run each streaming job as its own Spark application in `local[*]` mode inside a
container built from the **official, version-pinned `apache/spark:3.5.1`**
image, with the repo mounted at `/app`. No shared standalone master/worker.

## Consequences
- **Self-contained:** `make up` stands the whole pipeline up from a clean clone
  with no external image or sibling-repo dependency.
- **Isolation:** one job crashing or being redeployed does not affect the other
  two; each has its own driver, checkpoint dir, and Spark UI (`:8090`/`:8091`).
- **Mirrors production intent:** running a dedicated driver per streaming job is
  exactly how these deploy on Kubernetes (one Deployment per job) — closer to
  real streaming operations than co-tenanting jobs on one standalone cluster.
- **Scale-out path unchanged:** the jobs are plain `spark-submit` invocations;
  pointing `--master` at a standalone/YARN/K8s cluster is a one-line change per
  job when horizontal scale is actually needed.
- **Trade-off:** `local[*]` uses the container's cores only (no distribution
  across workers). Acceptable for the simulated ~200 events/sec load; the whole
  point of ADR 001's micro-batch choice was that per-event latency isn't required.
- Dependency JARs (`spark-sql-kafka`, `clickhouse-jdbc` + HTTP client) are
  resolved by `--packages` at submit time into a writable Ivy dir (`/tmp/.ivy2`),
  so the mounted code can stay read-only.
