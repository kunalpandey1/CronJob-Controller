# CronJob controller tutorial

This Kubebuilder project adds a namespaced `CronJob` API to Kubernetes. You write a schedule and a Job template. At each scheduled time, the tutorial controller creates a Kubernetes `batch/v1` Job, and the Job controller starts a Pod to run your container. The two included samples let you watch this happen in a local Kind cluster.

Use `apiVersion: batch.tutorial.kubebuilder.io/v1` in your manifests. Kubernetes also has a built-in CronJob with the same kind name. The commands below use `cronjobs.batch.tutorial.kubebuilder.io` to select the tutorial API explicitly.

## Architecture

```mermaid
flowchart TD
    CLI["kubectl apply -f config/samples/hello-every-two-minutes.yaml"]
    API["Kubernetes API server"]
    CM["cert-manager"]
    subgraph System["project-system namespace"]
        Service["project-webhook-service"]
        Secret["webhook-server-cert Secret"]
        subgraph Manager["project-controller-manager Pod"]
            Hooks["Defaulting and validating webhooks"]
            Controller["CronJob reconciler"]
        end
    end
    subgraph Workload["default namespace · sample workload"]
        CR["CronJob CR · hello-every-two-minutes"]
        Job["batch/v1 Job"]
        Pod["Pod running BusyBox"]
    end
    JobController["Kubernetes Job controller"]

    CLI --> API
    API -->|Admission request over HTTPS| Service
    Service -->|Port 9443| Hooks
    CM -.->|Issues serving certificate| Secret
    Secret -.->|Mounted TLS key and certificate| Hooks
    API -->|Persists admitted CR| CR
    CR -->|Watch event| Controller
    Controller -->|Updates status| CR
    Controller -->|Creates owned Job when due| Job
    Job -->|Watch event| JobController
    JobController -->|Creates Pod from Job template| Pod
    Job -->|Change triggers reconciliation| Controller
```

When you apply the sample, the API server sends it through admission. The webhooks supply defaults and validate the schedule before the API server saves the CR. The dotted arrows show how the webhook server gets its HTTPS credentials.

At the next even-numbered minute, the reconciler uses the CR's Job template to create a Job in the same namespace. The Kubernetes Job controller starts a Pod and records the outcome on the Job. That update triggers the tutorial reconciler to refresh the CronJob's status and apply its history limits. All resource watches and writes go through the API server.

## Deploy to Kind

Run the commands from the repository root. You need Go 1.26.0 or later, Make, Docker with the daemon running, Kind, and kubectl. The first build downloads dependencies, and the Kind node needs access to the cert-manager and sample container images.

### 1. Select the tutorial cluster

List your local clusters with `kind get clusters`. If `cronjob-tutorial` already exists, skip creation. For a fresh cluster, run:

```sh
kind create cluster --name cronjob-tutorial --wait 2m
```

Select its kubectl context for the rest of the walkthrough:

```sh
kubectl config use-context kind-cronjob-tutorial
kubectl get nodes
```

Look for `cronjob-tutorial-control-plane` with status `Ready`. The Makefile uses this current context for installation and deployment.

### 2. Set up webhook certificates

The API server calls the controller's webhooks over HTTPS. The deployment mounts its serving certificate from the `webhook-server-cert` Secret in `project-system`. cert-manager creates this Secret from the project's Certificate resource.

On a fresh tutorial cluster, install the cert-manager release pinned in the project's end-to-end tests. If cert-manager is already installed and available, continue to step 3.

```sh
kubectl apply --server-side -f https://github.com/cert-manager/cert-manager/releases/download/v1.21.1/cert-manager.yaml
kubectl wait -n cert-manager --for=condition=Available deployment --all --timeout=3m
```

### 3. Build, load, and deploy the controller

```sh
export IMG=kunal13/cronjob-controller:v0.1.0
make docker-build
kind load docker-image "$IMG" --name cronjob-tutorial
make deploy
```

Keep these commands in the same shell so Make picks up the exported image name. Loading the image copies the local build into Kind. For a new build, choose a new tag and repeat this sequence so the Deployment rolls out the updated image.

`make deploy` applies the CRD, RBAC, manager Deployment, Services, certificate resources, and webhook configurations. To install just the CRD, use `make install`. Both targets use server-side apply.

```sh
kubectl wait --for=condition=Established crd/cronjobs.batch.tutorial.kubebuilder.io --timeout=1m
kubectl wait -n project-system --for=condition=Ready certificate/project-serving-cert --timeout=2m
kubectl rollout status -n project-system deployment/project-controller-manager --timeout=3m
```

### 4. Run the sample CronJobs

| Sample | Schedule | What the container does |
| --- | --- | --- |
| [cronjob-sample](config/samples/batch_v1_cronjob.yaml) | Every minute | Prints the date and a greeting |
| [hello-every-two-minutes](config/samples/hello-every-two-minutes.yaml) | Every even-numbered minute | Prints `Hello from my second CronJob` |

The sample Kustomization currently lists `batch_v1_cronjob.yaml`. Apply that bundle and the second file individually to create both CRs in `default`:

```sh
kubectl apply -n default -k config/samples
kubectl apply -f config/samples/hello-every-two-minutes.yaml
kubectl get cronjobs.batch.tutorial.kubebuilder.io -n default
kubectl get jobs -n default -w
```

Wait for the next scheduled minute. Job names look like `hello-every-two-minutes-<unix-timestamp>`. Press Ctrl+C to stop watching. Replace the example Job name below with the completed Job's name to see the output from that run.

```sh
kubectl logs -n default job/hello-every-two-minutes-1796618280
```

## Write another CR under config/samples

1. Copy the working template with `cp config/samples/hello-every-two-minutes.yaml config/samples/hello-every-five-minutes.yaml`.
2. In the copy, set `metadata.name` to `hello-every-five-minutes` and `spec.schedule` to `"*/5 * * * *"`. Give each CR a unique name in its namespace. Applying a manifest with the same name updates the existing CR.
3. Change the container's `command` to `["echo", "Hello from the five-minute job"]`. Keep the custom API version and the rest of the template.
4. Apply and inspect the new CR:

```sh
kubectl apply -f config/samples/hello-every-five-minutes.yaml
kubectl describe cronjobs.batch.tutorial.kubebuilder.io hello-every-five-minutes -n default
```

To include the new CR whenever someone runs `kubectl apply -k config/samples`, add `- hello-every-five-minutes.yaml` under `resources` in [the sample Kustomization](config/samples/kustomization.yaml). Keep the scaffold marker in place. The running controller discovers new CRs automatically.

## CronJob fields and scheduling

| Field under `spec` | Behavior |
| --- | --- |
| `schedule` | Required cron expression. The five fields are minute, hour, day of month, month, and day of week. Quote the expression in YAML. |
| `jobTemplate` | Required Kubernetes Job template. Set the container image and command under `spec.template.spec.containers` inside the template. |
| `startingDeadlineSeconds` | How late a missed run may start. For example, `60` gives the controller one minute after the scheduled time to start it. |
| `concurrencyPolicy` | `Allow` permits overlapping Jobs (default). `Forbid` holds off while a previous Job is active. `Replace` requests deletion of active Jobs before creating the new one. |
| `suspend` | Set to `true` to pause new runs. Jobs already running can finish. Defaults to `false`. |
| `successfulJobsHistoryLimit` | Number of completed successful Jobs to retain. Webhook default is `3`. |
| `failedJobsHistoryLimit` | Number of failed Jobs to retain. Webhook default is `1`. |

On create or update, the admission webhooks fill in defaults and validate the schedule and name. Names can be up to 52 characters so the generated Job name has room for the timestamp. During reconciliation, the controller lists owned Jobs, updates `status.active`, `status.lastScheduleTime`, and conditions, prunes finished Jobs according to the history limits, and calculates the next run. Watching owned Jobs lets it update status when a run finishes.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| CRD apply fails with `metadata.annotations: Too long` | Use the repository's `make install` or `make deploy`. Client-side apply can exceed the annotation size limit when it copies the embedded Job schema into the last-applied annotation. |
| Pod stays in `ContainerCreating` with `FailedMount` for `webhook-server-cert` | Check `kubectl describe certificate project-serving-cert -n project-system`. Verify cert-manager is available, then rerun `make deploy` with your image exported. The kubelet retries the mount when the Secret appears. |
| Manager shows `ImagePullBackOff` | Check the image tag in `kubectl describe deployment project-controller-manager -n project-system`. Load that exact image into the named Kind cluster. |
| Rollout times out | Run `kubectl describe pods -n project-system -l control-plane=controller-manager` and read the Events section. Once the container starts, read its logs with `kubectl logs -n project-system deployment/project-controller-manager -c manager`. |
| The sample CR exists but no Job appears | Inspect the CR with `kubectl get cronjobs.batch.tutorial.kubebuilder.io cronjob-sample -n default -o yaml`. Check its schedule, suspension flag, conditions, and the controller logs. The debug message about sleeping until the next run includes the scheduled time. |

## Development and distribution

| Path | Contents |
| --- | --- |
| [api/v1](api/v1) | CronJob spec, status, and schema markers |
| [internal/controller](internal/controller) | Reconciliation, scheduling, and Job ownership |
| [internal/webhook/v1](internal/webhook/v1) | Admission defaults and validation |
| [cmd/main.go](cmd/main.go) | Manager startup and registration |
| [config/default](config/default) | Kustomize entry point used by the deployment |
| [config/samples](config/samples) | Example custom resources |
| [Makefile](Makefile) | Build, test, install, and release targets |

After changing API types or markers, run `make manifests generate` to regenerate manifests and DeepCopy code. After Go changes, run `make lint-fix` and `make test`. The tests use Ginkgo, Gomega, and envtest. For an end-to-end check, `make test-e2e` uses a dedicated Kind cluster named `project-test-e2e` by default and deletes it after a successful run. Select the tutorial context again before resuming the walkthrough.

For controller-only development on a fresh cluster, select its context, run `make install`, then run `ENABLE_WEBHOOKS=false make run` in a terminal. This starts the reconciler on your machine using your kubeconfig. Use the in-cluster walkthrough above to exercise webhook defaulting and validation. Stop the local process with Ctrl+C before deploying a manager against the same cluster.

To distribute the controller, set `IMG` to a tagged image in a registry you can push to, then run `make docker-build docker-push` and `make build-installer`. The latter writes `dist/install.yaml`. With cert-manager available and the image accessible, recipients can install the bundle with `kubectl apply --server-side -f dist/install.yaml`. Run `make help` for other targets.

## Cleanup

To stop just the two sample schedules and remove their owned Jobs:

```sh
kubectl delete -n default -f config/samples/batch_v1_cronjob.yaml -f config/samples/hello-every-two-minutes.yaml
```

To remove the entire tutorial installation from the selected cluster, run `make undeploy`. This deletes the CRD and its custom resources across namespaces, along with the project namespace and manager. To discard the dedicated Kind cluster and everything in it, run `kind delete cluster --name cronjob-tutorial`.

## License

Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

