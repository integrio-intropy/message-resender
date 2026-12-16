# message-resender

Kubernetes operator that automatically retries dead-lettered messages using declarative policies.

## Description

When a message consumer fails to process a message, the message broker routes it to a dead-letter queue. These messages often represent transient failures (downstream outage, rate limiting, temporary bugs) and can be safely retried.

message-resender automates this: for each `ResendPolicy` custom resource, the operator periodically drains the corresponding DLQ and republishes messages to the origin queue. It tracks drain results in the resource status and exposes Prometheus metrics.

A message is removed from the DLQ only after the broker has accepted the republished copy. If the origin queue is missing or rejects the message, the message stays in the DLQ and is counted as failed. On RabbitMQ, the drain then stops and the `ResendPolicy` reports `Ready=False` with reason `DrainFailed`. On Azure Service Bus, the drain logs the failure and continues with the next message.

### Supported brokers

| Broker | Flag | DLQ model |
|--------|------|-----------|
| **RabbitMQ** | `--broker-type=rabbitmq` | Configurable prefix (default `dlq-`) or per-queue override via `spec.dlqName` |
| **Azure Service Bus** | `--broker-type=azureservicebus` | Built-in `$deadletterqueue` sub-queue. Supports both queues and topic subscriptions (`topic/subscription` in `spec.queueName`) |

### CloudEvents and retry extensions

Messages are expected to be [CloudEvents](https://cloudevents.io/) in structured JSON mode (the event, including its attributes, in the message body). On every resend, message-resender sets two extensions in the body. This works the same for every broker.

- `retrycount` is set to one more than its current value, starting at `1`, so consumers can detect a retry. It is a JSON integer.
- `lastretry` is set to `true` on the final resend allowed by `spec.retry.maxRetries`, and removed on every other resend. It means message-resender will not resend the event again if it is dead-lettered once more. The broker may still redeliver it to the consumer before that, as it would any message.

Both extensions are owned by message-resender, and nothing else should write them. Bodies that are not structured CloudEvents are resent unchanged and never reach a retry limit.

## Getting Started

### Prerequisites

- Go 1.27+
- Docker 17.03+
- kubectl v1.11.3+
- Access to a Kubernetes cluster

### Build and deploy

```sh
# Build the container image
make docker-build IMG=<your-registry>/message-resender:<tag>

# Push to your registry
make docker-push IMG=<your-registry>/message-resender:<tag>

# Install CRDs
make install

# Deploy the operator
make deploy IMG=<your-registry>/message-resender:<tag>
```

The operator requires broker credentials. Create a secret and reference it in the manager deployment:

**RabbitMQ:**
```sh
kubectl create secret generic rabbitmq-credentials \
  -n message-resender-system \
  --from-literal=dsn='amqp://user:pass@rabbitmq.example.com:5672/vhost'
```

**Azure Service Bus (connection string):**
```sh
kubectl create secret generic asb-credentials \
  -n message-resender-system \
  --from-literal=connection-string='Endpoint=sb://mynamespace.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...'
```

**Azure Service Bus (managed identity):**
No secret needed — pass `--asb-namespace=mynamespace.servicebus.windows.net` and configure workload identity on the pod.

### Upgrading

Apply the CRD before upgrading the operator. Helm installs the CRD from the chart's `crds/` directory but never upgrades it:

```sh
kubectl apply -f charts/message-resender/crds/
```

With an outdated CRD, the API server silently drops fields it does not know, such as `spec.retry`, and the operator never sees them.

## Configuration

### Operator flags

| Flag | Default | Env fallback | Description |
|------|---------|-------------|-------------|
| `--broker-type` | `rabbitmq` | — | Broker type: `rabbitmq` or `azureservicebus` |
| `--rabbitmq-dsn` | — | `RABBITMQ_DSN` | RabbitMQ connection string |
| `--dlq-prefix` | `dlq-` | — | Default DLQ name prefix (RabbitMQ only) |
| `--asb-connection-string` | — | `ASB_CONNECTION_STRING` | Azure Service Bus connection string |
| `--asb-namespace` | — | `ASB_NAMESPACE` | Azure Service Bus namespace (for managed identity) |
| `--drain-interval` | `5m` | — | Interval between drain runs per queue |
| `--max-concurrent-drains` | `10` | — | Maximum concurrent drain operations |
| `--watch-namespaces` | — | — | Comma-separated namespaces to watch for `ResendPolicy` resources. Empty means cluster-wide |

### Prometheus metrics

All metrics carry `queue` and `host` labels.

| Metric | Type | Description |
|--------|------|-------------|
| `resend_messages_processed_total` | Counter | Messages dequeued from a DLQ and resent, parked or discarded |
| `resend_messages_succeeded_total` | Counter | Messages successfully republished |
| `resend_messages_failed_total` | Counter | Messages that failed to republish, park or discard |
| `resend_messages_exhausted_total` | Counter | Messages that reached `maxRetries` and were parked or discarded. Extra label `action`: `park` or `discard` |
| `resend_exhausted_messages` | Gauge | Messages that reached `maxRetries` and were left in the DLQ in the last drain run |
| `resend_last_run_timestamp_seconds` | Gauge | Unix timestamp of last drain run |
| `resend_run_duration_seconds` | Histogram | Duration of each drain run |

## CRD Reference

### ResendPolicy

```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: orders
spec:
  # Origin queue whose DLQ should be drained (required).
  # For Azure Service Bus topic subscriptions, use "topic/subscription".
  queueName: orders

  # Override the DLQ name derivation (optional, RabbitMQ only).
  # When omitted, the DLQ name is derived as <dlqPrefix><queueName>.
  dlqName: ""

  # Limit how many times a message is resent (optional).
  # When omitted, messages are resent without limit.
  retry:
    # Number of resends; 0 or omitted means no limit.
    maxRetries: 5
    # What happens to a message that has reached maxRetries:
    # Leave (default), Park or Discard.
    onExhausted: Park
    # Queue exhausted messages are moved to. Required with Park and
    # not allowed otherwise. It must already exist.
    parkingQueueName: orders.parked
```

### Retry limit

A message is **exhausted** when the `retrycount` in its CloudEvent body has reached `maxRetries`. With `maxRetries: 3`, a message is resent with `retrycount` 1, 2 and 3 (the last one with `lastretry: true`). If it is dead-lettered again after that, it is exhausted and handled according to `onExhausted`:

| `onExhausted` | Effect |
|---------------|--------|
| `Leave` | The message stays in the DLQ. Every drain run skips it again; it shows up in `status.lastRunStats.exhausted` and the `resend_exhausted_messages` metric |
| `Park` | The message is moved unchanged to `parkingQueueName`. If that queue does not exist, the message stays in the DLQ and the policy reports `Ready=False` with reason `DrainFailed` |
| `Discard` | The message is removed from the DLQ. Its message ID is logged |

- Lowering `maxRetries` exhausts messages that are already past the new limit on the next drain run, without a resend carrying `lastretry`.
- Raising `maxRetries` makes exhausted messages left in the DLQ eligible for resending again.
- `parkingQueueName` must differ from the origin queue and the DLQ. Otherwise the policy reports `Ready=False` with reason `InvalidSpec`. For an Azure Service Bus topic subscription, it must also differ from the topic.
- On Azure Service Bus, a message left in the DLQ comes back when its lock expires, and the drain run stops there. With many exhausted messages left in the DLQ, later messages may wait several runs before they are resent. Use `Park` or `Discard` to avoid this.

### Status

```yaml
status:
  conditions:
    - type: Ready
      status: "True"
      reason: DrainSucceeded
      message: "Processed 5 messages (4 succeeded, 0 failed, 1 exhausted)"
  observedGeneration: 1
  lastRunTime: "2026-03-06T12:00:00Z"
  lastRunStats:
    processed: 5
    succeeded: 4
    failed: 0
    exhausted: 1
```

### Examples

**RabbitMQ — simple queue:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: orders
spec:
  queueName: orders
```

**RabbitMQ — custom DLQ name:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: payments
spec:
  queueName: payments
  dlqName: payments.dead-letter
```

**RabbitMQ — at most 5 resends, then park:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: invoices
spec:
  queueName: invoices
  retry:
    maxRetries: 5
    onExhausted: Park
    parkingQueueName: invoices.parked
```

**Azure Service Bus — at most 3 resends, then discard:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: notifications
spec:
  queueName: notifications
  retry:
    maxRetries: 3
    onExhausted: Discard
```

**Azure Service Bus — queue:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: orders
spec:
  queueName: orders
```

**Azure Service Bus — topic subscription:**
```yaml
apiVersion: messaging.intropy.io/v1
kind: ResendPolicy
metadata:
  name: orders-processor
spec:
  queueName: orders-topic/processor-subscription
```

## Uninstall

```sh
kubectl delete -k config/samples/
make undeploy
make uninstall
```

## Contributing

Run `make help` for all available targets. Key commands:

```sh
make test        # Unit tests + envtest
make lint        # Lint with golangci-lint
make manifests   # Regenerate CRDs and RBAC from markers
```

CI runs on pull requests and on pushes to `main`. It also builds the image and scans it for CVEs. See [Vulnerability scanning](#vulnerability-scanning).

After changing the CRD, copy `config/crd/bases/` to `charts/message-resender/crds/`.

AI coding agents: see [AGENTS.md](AGENTS.md). `CLAUDE.md` points to it.

## Dependency updates

[Renovate](https://docs.renovatebot.com) (the Mend-hosted app) keeps dependencies up to date. The configuration is in [`renovate.json`](renovate.json).

- It runs on Monday mornings (Europe/Stockholm) and only targets `main`.
- It updates direct Go modules, the Go version, the base image, the tool versions in the `Makefile` and `.custom-gcl.yml`, and GitHub Actions. The images and actions are pinned by digest. It does not touch the devcontainer, `config/`, the chart or Trivy.
- Indirect Go modules (`// indirect`) only get security updates.
- The Go version lives in `go.mod`. CI and release read it from there (`go-version-file`), and Renovate updates `go.mod` and the `golang` builder image together.
- A new version must be at least 3 days old. The Go version, base images and security fixes do not wait.
- Security fixes skip the schedule, come as one `vulnerable dependencies` PR and get the `security` label.

Updates are grouped. The commit type says whether the update ships, not how big it is: a new dependency version is a fix for us, not a feature. So every update that ships is `fix(deps)`.

| Group | Patch and digest | Minor | Major |
|---|---|---|---|
| Go (`go.mod` go directive, builder image) | `fix(deps)`, automerged | `fix(deps)`, review | `fix(deps)`, review |
| Kubernetes (`k8s.io/*`, `controller-runtime`) | `fix(deps)`, automerged | `fix(deps)`, review | `fix(deps)`, review |
| Go modules (other direct modules) | `fix(deps)`, automerged | `fix(deps)`, review | `fix(deps)`, review |
| Base images (distroless) | `fix(deps)`, automerged | | |
| Security fixes (any module) | `fix(deps)`, review | `fix(deps)`, review | `fix(deps)`, review |
| Test dependencies (ginkgo, gomega) | `chore(deps)`, automerged | `chore(deps)`, automerged | `chore(deps)`, review |
| Dev tools (kustomize, controller-gen, golangci-lint) | `chore(deps)`, automerged | `chore(deps)`, automerged | `chore(deps)`, review |
| GitHub Actions | `ci(deps)`, automerged | `ci(deps)`, automerged | `ci(deps)`, review |

`golang.org/x/*` modules never release patches, so their minor updates are automerged like patches.

Major updates get a PR only after someone ticks them in the Dependency Dashboard issue. Automerge waits for the required checks on `main`. Renovate cannot run `make manifests`. If an update changes generated files, `verify-manifests` fails and the PR needs a person.

Keep the PR title when you merge a Renovate PR. The [automatic patch release](#automatic-patch-releases) reads it. If a Renovate PR needs a code change, push it to the PR branch. The release then waits for an admin, see below.

## Releasing

A release starts when a version tag is pushed. Admins push tags by hand. The auto-release workflow pushes patch tags for Renovate updates, see [Automatic patch releases](#automatic-patch-releases).

To release by hand (admins only):

```sh
git checkout main && git pull
git tag v1.2.0
git push origin v1.2.0
```

| Tag | Use for | Allowed from |
|---|---|---|
| `vX.Y.Z` | Final release | A commit on `main` |
| `vX.Y.Z-rc.N` | Release candidate (pre-release) | Any branch |

The release workflow runs these steps in order. Each step runs only if the one before it passed:

1. **Validate** the tag format. A final release must be on `main`.
2. **Test** with `make test`.
3. **Build and scan** the image. The release stops here if the image has a fixable HIGH or CRITICAL CVE.
4. **Push the image** `harbor.intropy.io/platform/message-resender:1.2.0`. Final releases also move `latest`.
5. **Push the Helm chart** `message-resender` version `1.2.0` to `oci://harbor.intropy.io/platform-charts`.
6. **Create the GitHub release** with generated release notes. Release candidates are marked as pre-releases. A final release also closes the open `release-needed` issue.

Nothing is published until the scan has passed. The image pushed in step 4 is the image scanned in step 3.

Do not use "Publish release" in the GitHub UI. It does not start a release, and the workflow fails if a GitHub release for the tag already exists.

### When a release fails

If the release stops before step 4, nothing has been published. Only the tag exists. Fix the problem, then either:

- release the next version (for example `v1.2.1`, or `v1.2.0-rc.2` for a release candidate), or
- delete the tag and push it again on the fixed commit (admins only):

  ```sh
  git push --delete origin v1.2.0
  git tag -d v1.2.0
  git tag v1.2.0 <fixed-commit>
  git push origin v1.2.0
  ```

If it stops after step 4, the image was already published. Release the next version instead of reusing the tag.

### Automatic patch releases

The auto-release workflow runs every Monday at 09:00 UTC, after Renovate's automerges. It looks at every commit on `main` since the last stable tag (`vX.Y.Z`; release candidates do not count).

Renovate's updates are released automatically. Our own changes are not: an admin releases them by hand. A Renovate update counts as verified once it is on `main`: patches passed CI and were automerged, and minor, major and security updates were also reviewed by the person who merged them.

| Commits since the last release | Result |
|---|---|
| All by Renovate, at least one `fix(deps)` | Tags the next patch version. The release workflow does the rest. |
| All by Renovate, only `chore(deps)` and `ci(deps)` | Nothing. Nothing that ships has changed. |
| At least one of our own commits, or a Renovate PR that someone pushed a change to | Nothing is tagged. If Renovate updates that ship are waiting, it opens a `release-needed` issue (or updates the open one) and assigns the people in `RELEASE_ASSIGNEES`. An admin releases by hand. |

A commit counts as Renovate's when its author is `renovate[bot]`, its type is `fix(deps)`, `chore(deps)` or `ci(deps)`, and it has no `Co-authored-by` line for a person. When a person pushes to a Renovate PR, GitHub adds that line on squash merge. Pressing **Update branch** on a Renovate PR adds it too. Let Renovate rebase its own PRs instead.

The job summary of each run lists the commits and the decision. To check by hand, run the workflow from the Actions tab. It runs as a dry run unless you untick **dry-run**.

The workflow needs:

| Name | Kind | Value |
|---|---|---|
| `RELEASE_APP_CLIENT_ID` | Variable | Client ID of the release GitHub App |
| `RELEASE_APP_PRIVATE_KEY` | Secret in the `release` environment | Private key of the release GitHub App |
| `RELEASE_ASSIGNEES` | Variable (optional) | Comma-separated GitHub user names to assign to the `release-needed` issue, for example `alice,bob` |
| `BOT_AUTHORS` | Variable (optional) | Extended regex of bot author names. Default `renovate\[bot\]`. |

The `release` environment only allows the `main` branch and `v*` tags. A workflow on any other branch cannot read its secrets.

The release app has only **Contents: write** and is a bypass actor on the `tags` ruleset. Tags pushed with the workflow's own `GITHUB_TOKEN` would not start the release workflow.

## Vulnerability scanning

Every pull request, every push to `main` and every release scans the image with [Trivy](https://trivy.dev). The scan covers the base image and the Go modules in the `manager` binary, including indirect ones.

- **Blocks:** any HIGH or CRITICAL CVE that has a fix. On a pull request the check fails. On a release, nothing is published.
- **Does not block:** CVEs with no fix, and lower severities.
- **Also blocks:** a scan that cannot run, for example when the vulnerability database download fails. Re-run the job.

Results show up in the job summary of the workflow run, and under **Security → Code scanning** in GitHub.

Most findings are in Go modules. To fix one, run `go get <module>@<fixed version>` and `go mod tidy`, then `make test` and `make lint`.

### Skipping a CVE

If a CVE cannot be fixed right away (for example, there is no fixed version yet), add it to `.trivyignore.yaml`:

```yaml
vulnerabilities:
  - id: CVE-2026-12345
    statement: No fixed version of the module yet. Tracked in INTROPY-123.
    expired_at: 2027-01-31
```

- `statement` says why we skip it and where the fix is tracked.
- `expired_at` is at most 45 days ahead. After that date the CVE blocks again.
- The entry is reviewed like any other change.

## License

This project is licensed under the [MIT License](LICENSE).
