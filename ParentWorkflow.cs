using Dapr.Workflow;

public record ParentResult(string[] Results, string Summary);

// Fan out / fan in over detached children.
// Fan out: start one detached (top-level) child per key, all in parallel.
// Fan in: wait for every child to raise "child-done-<key>" back on the parent,
// then combine the results in one activity.
public sealed class ParentWorkflow : Workflow<string[], ParentResult>
{
    public override async Task<ParentResult> RunAsync(WorkflowContext context, string[] keys)
    {
        // Subscribe before starting the children. Events that arrive early are buffered anyway.
        var done = keys.Select(k => context.WaitForExternalEventAsync<string>(EventName(k))).ToArray();

        // Fan out: schedule every child at once in parallel.
        // Built-in detached workflow: top-level, no parent link, so it can be rerun.
        // Explicit instance ID so the operator can find the child.
        await Task.WhenAll(keys.Select(key => context.ScheduleNewDetachedWorkflowAsync(
            nameof(ChildWorkflow),
            ChildWorkflow.InstanceIdFor(context.InstanceId, key),
            new ChildInput(context.InstanceId, key))));

        // Fan in: completes only when every child has reported back.
        // A failed child blocks this until it is rerun and reports.
        var results = await Task.WhenAll(done);

        var summary = await context.CallActivityAsync<string>(nameof(AggregateActivity), results);
        return new ParentResult(results, summary);
    }

    // Keyed by the unit of work, never by the child instance ID: a rerun child has a new ID.
    public static string EventName(string key) => $"child-done-{key}";
}

public sealed class AggregateActivity : WorkflowActivity<string[], string>
{
    public override Task<string> RunAsync(WorkflowActivityContext context, string[] results) =>
        Task.FromResult($"{results.Length} children done: {string.Join(", ", results)}");
}
