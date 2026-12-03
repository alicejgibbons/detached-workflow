// Workaround for "a child workflow cannot be rerun":
// run each detached child workflow as an independent top-level workflow and have it raise an
// event on the parent when it is done. A top-level workflow can be rerun.
using Dapr.Workflow;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDaprWorkflow(o =>
{
    o.RegisterWorkflow<ParentWorkflow>();
    o.RegisterWorkflow<DetachedChildWorkflow>();
    o.RegisterActivity<WorkActivity>();
    o.RegisterActivity<NotifyParentActivity>();
    o.RegisterActivity<AggregateActivity>();
});
var app = builder.Build();
await app.StartAsync();

var client = app.Services.GetRequiredService<DaprWorkflowClient>();

var parentId = await client.ScheduleNewWorkflowAsync(nameof(ParentWorkflow), input: new[] { "a", "b", "c", "d", "e" });

// The parent fans out to five detached child workflows that run in parallel.
// Detached child workflow "b" fails on its first run (see WorkActivity). The others finish,
// but the parent's fan-in keeps waiting for "b".
var failedDetachedChildId = DetachedChildWorkflow.InstanceIdFor(parentId, "b");
WorkflowState detachedChild;
do
{
    await Task.Delay(500);
    detachedChild = await client.GetWorkflowStateAsync(failedDetachedChildId);
} while (detachedChild.RuntimeStatus != WorkflowRuntimeStatus.Failed);
Console.WriteLine($"detached child workflow {failedDetachedChildId}: {detachedChild.RuntimeStatus}");
Console.WriteLine($"parent {parentId}: {(await client.GetWorkflowStateAsync(parentId)).RuntimeStatus}");

// Rerun the failed detached child workflow from event 0 (the TaskScheduled of WorkActivity).
// The rerun gets a NEW instance ID, but its input still names the original
// parent and key, so it unblocks the parent that is still waiting.
var rerunId = await client.RerunWorkflowFromEventAsync(failedDetachedChildId, 0);
Console.WriteLine($"rerun detached child workflow as {rerunId}");

var parent = await client.WaitForWorkflowCompletionAsync(parentId);
Console.WriteLine($"parent {parentId}: {parent.RuntimeStatus}, output: {parent.ReadOutputAs<ParentResult>()!.Summary}");

await app.StopAsync();
