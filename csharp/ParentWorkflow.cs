using Dapr.Workflow;

public record ParentResult(string[] Results, string Summary);

// Fan out / fan in over detached child workflows.
// Fan out: start one detached child workflow (top-level) per key, all in parallel.
// Fan in: wait for every detached child workflow to raise "detached-child-done-<key>"
// back on the parent,
// then combine the results in one activity.
public sealed class ParentWorkflow : Workflow<string[], ParentResult>
{
    public override async Task<ParentResult> RunAsync(WorkflowContext context, string[] keys)
    {
        // Subscribe before starting the detached child workflows. Events that arrive early are buffered anyway.
        var done = keys.Select(k => context.WaitForExternalEventAsync<string>(EventName(k))).ToArray();

        // Fan out: schedule every detached child workflow at once in parallel.
        // Built-in detached workflow: top-level, no parent link, so it can be rerun.
        // Explicit instance ID so the operator can find the detached child workflow.
        await Task.WhenAll(keys.Select(key => context.ScheduleNewDetachedWorkflowAsync(
            nameof(DetachedChildWorkflow),
            DetachedChildWorkflow.InstanceIdFor(context.InstanceId, key),
            new DetachedChildInput(context.InstanceId, key))));

        // Fan in: completes only when every detached child workflow has reported back.
        // A failed detached child workflow blocks this until it is rerun and reports.
        var results = await Task.WhenAll(done);

        var summary = await context.CallActivityAsync<string>(nameof(AggregateActivity), results);
        return new ParentResult(results, summary);
    }

    // Keyed by the unit of work, never by the instance ID: a rerun detached child workflow has a new ID.
    public static string EventName(string key) => $"detached-child-done-{key}";
}

public sealed class AggregateActivity : WorkflowActivity<string[], string>
{
    public override Task<string> RunAsync(WorkflowActivityContext context, string[] results) =>
        Task.FromResult($"{results.Length} detached child workflows done: {string.Join(", ", results)}");
}
