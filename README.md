# ydbops

`ydbops` utility is used to perform various ad-hoc and maintenance operations on YDB clusters.

For comprehensive documentation, refer to [ydb.tech](https://ydb.tech/docs/en/reference/ydbops/)

## Quick non-comprehensive cheatsheet:

Please browse the `ydbops --help` first. Then read along for examples (substitute your own values).

#### Restart baremetal storage hosts

```
ydbops restart --storage \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --ssh-args=pssh,-A,-J,<bastion-fqdn>,--ycp-profile,prod,--no-yubikey \
  --verbose --hosts=<node1-fqdn>,<node2-fqdn>,<node3-fqdn>
```

#### Restarting hosts without specifying filters will restart all of them

```
ydbops restart --storage \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --ssh-args=pssh,-A,-J,<bastion-fqdn>,--ycp-profile,prod,--no-yubikey \
  --verbose
```

##### Run hello-world on remote hosts

```
ydbops run \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --availability-mode strong --verbose --hosts=7,8 \
  --payload ./tests/payloads/payload-echo-helloworld.sh
```

##### Restart hosts using a custom payload

```
ydbops run \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --availability-mode strong --verbose --hosts=5,6 \
  --payload ./tests/payloads/payload-restart-ydbd.sh
```

##### Restart storage in k8s

An example of authenticating with static credentials:

```
export YDB_PASSWORD=password_123
ydbops restart --storage \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --availability-mode strong --verbose --hosts=7,8 \
  --user jorres --kubeconfig ~/.kube/config
```

##### Restart tenant in k8s concurrently


An example of concurrent restarts will spawn 6 goroutines in total for node restarts. 2 per tenant and 3 inner goroutines for each tenant.
And this will make sure to not restart nodes from more than 2 tenants at the same time:

```
export YDB_PASSWORD=password_123
ydbops restart --tenant \
  --endpoint grpc://<cluster-fqdn> \
  --database /Root \
  --availability-mode strong --verbose --hosts=7,8 \
  --user jorres --kubeconfig ~/.kube/config \
  --nodes-inflight 3 \
  --tenants-inflight 2
```

##### Authenticate with federated credentials

Exchange a workload JWT for a YDB ticket using a target identity. Tickets are cached and refreshed automatically.

```
ydbops --endpoint grpcs://<cluster-fqdn>:2135 \
  --oauth2-token-endpoint https://<sts-host>/token \
  --oauth2-subject-token <target-identity> \
  --oauth2-subject-token-type <subject-token-type> \
  --oauth2-actor-token-file /path/to/token \
  maintenance list
```

---

## Check a restart without restarting nodes

Add `--dry-run` to `ydbops restart` with the same node filters and connection
options as a normal restart. It checks:

- CMS lock availability for each selected node independently, using
  `CreateMaintenanceTask` with `task_options.dry_run=true`. A pending lock is
  reported immediately; the command does not wait for permission.
- Existing drain actions from all users, matched by node ID or host, even when
  `--with-drain` is not set. A failed task listing or read fails the check.
- SSH access by running `true` through the configured `ssh`, `pssh`, or `nssh`.
  With `--kubeconfig`, it checks the corresponding pod and submits a Kubernetes
  dry-run deletion (`dryRun=All`) instead of connecting by SSH.

Results and problems are logged for each node, followed by a summary. Independent
checks continue after failures; any failed check or an empty selection produces
a nonzero exit code. Each CMS or access check is bounded to 30 seconds.
The command does not clean up existing CMS tasks, create drain tasks, restart
services, or actually delete pods. It requires server support for CMS and
Kubernetes dry-run requests and never falls back to a real operation.
Success describes current conditions, not a reservation or a guarantee that
all selected nodes can be locked simultaneously. Process health and permission
to run `sudo systemctl restart` are not checked by the SSH probe.

## Drain before restart

`ydbops restart --with-drain` creates a separate CMS drain task for each node
before restarting it and polls `Ydb.Maintenance.V1.MaintenanceService/GetMaintenanceTask`
until the drain action reaches `ACTION_STATUS_PERFORMED`.

| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `--with-drain` | bool | `false` | Drain each node before restarting it. |
| `--drain-wait-timeout` | duration | `15m` | Maximum drain wait, e.g. `5s`, `10m`, `3h`. |
| `--drain-wait-timeout-action` | string | `stop` | `stop` returns an error and stops the restart; `force` logs a warning and continues after a drain timeout. |

```bash
ydbops restart --with-drain --drain-wait-timeout 10m --drain-wait-timeout-action force
```

Transient `GetMaintenanceTask` errors (gRPC `Unavailable`/`DeadlineExceeded` or
CMS `UNAVAILABLE`) are retried until the original `--drain-wait-timeout` expires.
At that deadline, `stop` returns an error; `force` logs a warning and restarts the
node even if drain completion could not be confirmed. Permanent status errors,
including `NOT_FOUND` and `UNAUTHORIZED`, stop the operation immediately even with
`force`. Cancellation also stops the operation. Drain tasks are removed after the
node restart or when draining fails.

## For developers:

### Prerequisites

- Go 1.21
- `changie` tool for keeping a changelog

### How to build

Execute `make build-in-docker`, you will get binaries for Linux and MacOS, both amd and arm.

### How to run tests

Ginkgo testing library is used. Do:

```
ginkgo test -vvv ./tests
```

### How to develop

- develop a feature
- invoke `changie new` and complete a small interactive form. (Get changie from https://changie.dev )
- don't forget to changie-generated file to your PR into master branch

### How to release a new version

1. Invoke Github action `create-release-pr` job, it will create a PR with `CHANGELOG.md` containing all diffs 
2. After making sure that `CHANGELOG.md` looks nice, just merge the PR from step 1, and the commit into master
   will be automatically tagged, and a new release with new binaries will be automatically published!
