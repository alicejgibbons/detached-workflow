# Detached workflow fan-out/fan-in

A Dapr Workflow demo in .NET. It shows how to rerun a failed child of a fan-out.

A normal child workflow cannot be rerun on its own. This demo avoids that limit:

- **Fan out:** `ParentWorkflow` starts one *detached* `ChildWorkflow` for each key, all at the same time. A detached workflow is a top-level workflow with no link to its parent, so it can be rerun.
- **Report back:** each child does its work. Then it raises a `child-done-<key>` event on the parent.
- **Fan in:** the parent waits for an event from every child. Then `AggregateActivity` combines the results.

The event name uses the key, not the child's instance ID. So a rerun child, which gets a new instance ID, still unblocks the parent.

`Program.cs` runs the scenario end to end:

1. Starts the parent with five keys: `a` to `e`.
2. Child `b` fails on its first try (see `WorkActivity`). The other four finish, and the parent keeps waiting.
3. Reruns the failed child from event 0.
4. The parent completes with all five results and the program exits.

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Diagrid CLI](https://docs.diagrid.io/catalyst/references/cli-reference/intro), signed in to your organization:

  ```sh
  diagrid login
  ```

## Run it in Catalyst

### 1. Create a new project

Create a project with the Diagrid-managed workflow store, and make it your default:

```sh
diagrid project create detached-workflow --enable-managed-workflow --wait --use
```

### 2. Run the app

`diagrid dev run` creates the App ID `detached-workflow` in the project if it does not exist yet. It sets `DAPR_GRPC_ENDPOINT`, `DAPR_HTTP_ENDPOINT` and `DAPR_API_TOKEN` for the app, then starts it:

```sh
diagrid dev run --project detached-workflow --id detached-workflow -- dotnet run
```

The app runs no server, so it takes no `--app-port`.

The output ends like this:

```text
child <parent-id>-b: Failed
parent <parent-id>: Running
rerun child as <new-child-id>
parent <parent-id>: Completed, output: 5 children done: a done, b done, c done, d done, e done
```

One `fail:` log line from `WorkflowWorker` appears before that. It is the planned failure of child `b`.

### 3. Look at the runs

List every workflow run in the project: one parent, five children, and the rerun of `b`:

```sh
diagrid workflow list --project detached-workflow --id detached-workflow
```

Show one run:

```sh
diagrid workflow get <instance-id> --project detached-workflow --id detached-workflow
```

You can also open the project in the [Catalyst console](https://catalyst.diagrid.io) and look at the runs under **Workflows**.

### Rerun a child yourself

`Program.cs` reruns the failed child itself. To do it from the CLI instead, rerun the failed child from event 0:

```sh
diagrid workflow rerun --project detached-workflow --id detached-workflow \
  --instance-id <parent-id>-b --event-id 0
```

For this to unblock a waiting parent, the parent must still be running. If you comment out the rerun in `Program.cs` to try this, the program waits for the parent until you rerun the child.

## Clean up

Delete the project when you are done:

```sh
diagrid project delete detached-workflow
```

## Run without `diagrid dev run`

The app reads its connection from environment variables, so you can run it with plain `dotnet run`. Put the values in a `.env` file. It is listed in `.gitignore`.

```sh
DAPR_GRPC_ENDPOINT=<project gRPC URL>
DAPR_HTTP_ENDPOINT=<project HTTP URL>
DAPR_API_TOKEN=<App ID API token>
APP_ID=detached-workflow
```

Get the values with:

```sh
diagrid project get detached-workflow
diagrid appid get detached-workflow --project detached-workflow --all
```

Then:

```sh
set -a && source .env && set +a
dotnet run
```
