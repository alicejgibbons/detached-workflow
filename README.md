# Detached workflow fan-out/fan-in

A Dapr Workflow demo in two languages, with the same business logic in each:

| Folder | Language | SDK |
| --- | --- | --- |
| [`csharp/`](csharp) | .NET 10 | `Dapr.Workflow` 1.19.1 |
| [`python/`](python) | Python 3.10+ | `dapr[workflow]` 1.19.0 |

It shows how to rerun a failed detached child workflow in a fan-out.

A normal child workflow cannot be rerun on its own. This demo avoids that limit:

- **Fan out:** `ParentWorkflow` starts one detached child workflow, `DetachedChildWorkflow`, for each key, all at the same time. A detached workflow is a top-level workflow with no link to its parent, so it can be rerun.
- **Report back:** each detached child workflow does its work. Then it raises a `detached-child-done-<key>` event on the parent.
- **Fan in:** the parent waits for an event from every detached child workflow. Then `AggregateActivity` combines the results.

The event name uses the key, not the instance ID. So a rerun detached child workflow, which gets a new instance ID, still unblocks the parent.

Each app runs the scenario end to end:

1. Starts the parent with five keys: `a` to `e`.
2. Detached child workflow `b` fails on its first try (see `WorkActivity`). The other four finish, and the parent keeps waiting.
3. Reruns the failed detached child workflow from the point where it scheduled `WorkActivity`.
4. The parent completes with all five results and the app exits.

## How the two samples differ

The business logic is the same. Two SDK details differ:

- **Starting a detached child workflow.** The .NET SDK starts it from the workflow with `ScheduleNewDetachedWorkflowAsync`. The Python SDK has no such call, so the Python parent starts each detached child workflow from an activity, `StartDetachedChildActivity`, that uses the workflow client. That activity checks whether the detached child workflow already exists, so a retry does not start it twice.
- **History event IDs.** The .NET SDK numbers tasks from 0 and the Python SDK from 1. The C# app reruns from event 0. The Python app looks up the `WorkActivity` event in the detached child workflow's history.

## Prerequisites

- [Diagrid CLI](https://docs.diagrid.io/catalyst/references/cli-reference/intro), signed in to your organization:

  ```sh
  diagrid login
  ```

- For C#: [.NET 10 SDK](https://dotnet.microsoft.com/download)
- For Python: Python 3.10 or later

## Run it in Catalyst

### 1. Create a new project

Create a project with the Diagrid-managed workflow store, and make it your default:

```sh
diagrid project create detached-workflow --enable-managed-workflow --wait --use
```

Both samples can share this project. Each runs under its own App ID.

### 2. Run an app

`diagrid dev run` creates the App ID in the project if it does not exist yet. It sets `DAPR_GRPC_ENDPOINT`, `DAPR_HTTP_ENDPOINT` and `DAPR_API_TOKEN` for the app, then starts it. The apps run no server, so they take no `--app-port`.

**C#:**

```sh
cd csharp
diagrid dev run --project detached-workflow --id detached-workflow-csharp -- dotnet run
```

**Python:**

```sh
cd python
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
diagrid dev run --project detached-workflow --id detached-workflow-python -- .venv/bin/python app.py
```

The output ends like this. The Python app prints the statuses in capitals, such as `FAILED`.

```text
detached child workflow <parent-id>-b: Failed
parent <parent-id>: Running
rerun detached child workflow as <new-instance-id>
parent <parent-id>: Completed, output: 5 detached child workflows done: a done, b done, c done, d done, e done
```

One failure log line appears before that. It is the planned failure of detached child workflow `b`.

### 3. Look at the runs

List every workflow run for an App ID: one parent, five detached child workflows, and the rerun of `b`:

```sh
diagrid workflow list --project detached-workflow --id detached-workflow-csharp
```

Show one run:

```sh
diagrid workflow get <instance-id> --project detached-workflow --id detached-workflow-csharp
```

Use `--id detached-workflow-python` for the Python runs. You can also open the project in the [Catalyst console](https://catalyst.diagrid.io) and look at the runs under **Workflows**.

### Rerun a detached child workflow yourself

The apps rerun the failed detached child workflow themselves. To do it from the CLI instead, rerun it from the event that scheduled `WorkActivity`. That is event `0` for C# and event `1` for Python:

```sh
diagrid workflow rerun --project detached-workflow --id detached-workflow-csharp \
  --instance-id <parent-id>-b --event-id 0
```

For this to unblock a waiting parent, the parent must still be running. If you remove the rerun from the app to try this, the app waits for the parent until you rerun the detached child workflow.

## Clean up

Delete the project when you are done:

```sh
diagrid project delete detached-workflow
```

## Run without `diagrid dev run`

The apps read their connection from environment variables, so you can run them without `diagrid dev run`. Put the values in a `.env` file in the app's folder. `.env` is listed in `.gitignore`.

```sh
DAPR_GRPC_ENDPOINT=<project gRPC URL>
DAPR_HTTP_ENDPOINT=<project HTTP URL>
DAPR_API_TOKEN=<App ID API token>
APP_ID=detached-workflow-csharp
```

Get the values with:

```sh
diagrid project get detached-workflow
diagrid appid get detached-workflow-csharp --project detached-workflow --all
```

Then, from the app's folder:

```sh
set -a && source .env && set +a
dotnet run                   # C#
.venv/bin/python app.py      # Python
```
