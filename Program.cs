// Workaround for "a child workflow cannot be rerun":
// run each child as an independent top-level workflow and have it raise an
// event on the parent when it is done. A top-level workflow can be rerun.
using Dapr.Workflow;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDaprWorkflow(o =>
{
    o.RegisterWorkflow<ParentWorkflow>();
    o.RegisterWorkflow<ChildWorkflow>();
    o.RegisterActivity<WorkActivity>();
    o.RegisterActivity<NotifyParentActivity>();
    o.RegisterActivity<AggregateActivity>();
});
var app = builder.Build();
await app.StartAsync();

var client = app.Services.GetRequiredService<DaprWorkflowClient>();

var parentId = await client.ScheduleNewWorkflowAsync(nameof(ParentWorkflow), input: new[] { "a", "b", "c", "d", "e" });

// The parent fans out to five children that run in parallel.
// Child "b" fails on its first run (see WorkActivity). The others finish,
// but the parent's fan-in keeps waiting for "b".
var failedChildId = ChildWorkflow.InstanceIdFor(parentId, "b");
WorkflowState child;
do
{
    await Task.Delay(500);
    child = await client.GetWorkflowStateAsync(failedChildId);
} while (child.RuntimeStatus != WorkflowRuntimeStatus.Failed);
Console.WriteLine($"child {failedChildId}: {child.RuntimeStatus}");
Console.WriteLine($"parent {parentId}: {(await client.GetWorkflowStateAsync(parentId)).RuntimeStatus}");

// Rerun the failed child from event 0 (the TaskScheduled of WorkActivity).
// The rerun gets a NEW instance ID, but its input still names the original
// parent and key, so it unblocks the parent that is still waiting.
var rerunId = await client.RerunWorkflowFromEventAsync(failedChildId, 0);
Console.WriteLine($"rerun child as {rerunId}");

var parent = await client.WaitForWorkflowCompletionAsync(parentId);
Console.WriteLine($"parent {parentId}: {parent.RuntimeStatus}, output: {parent.ReadOutputAs<ParentResult>()!.Summary}");

await app.StopAsync();
