using Dapr.Workflow;

public record ChildInput(string ParentId, string Key);
public record ChildResult(string ParentId, string Key, string Result);

// Child: runs as an independent top-level workflow, then raises an event on the parent.
public sealed class ChildWorkflow : Workflow<ChildInput, string>
{
    public static string InstanceIdFor(string parentId, string key) => $"{parentId}-{key}";

    public override async Task<string> RunAsync(WorkflowContext context, ChildInput input)
    {
        // If this throws, the child fails and the parent is NOT notified:
        // it keeps waiting until someone reruns the child.
        var result = await context.CallActivityAsync<string>(nameof(WorkActivity), input.Key);

        // Last step: tell the parent. An activity + client is used because the
        // Dapr runtime does not deliver WorkflowContext.SendEvent.
        await context.CallActivityAsync(nameof(NotifyParentActivity), new ChildResult(input.ParentId, input.Key, result));
        return result;
    }
}

public sealed class WorkActivity : WorkflowActivity<string, string>
{
    private static int failuresLeft = 1;

    public override Task<string> RunAsync(WorkflowActivityContext context, string key)
    {
        if (key == "b" && Interlocked.Decrement(ref failuresLeft) >= 0)
        {
            throw new InvalidOperationException("simulated failure");
        }
        return Task.FromResult($"{key} done");
    }
}

public sealed class NotifyParentActivity(DaprWorkflowClient client) : WorkflowActivity<ChildResult, bool>
{
    public override async Task<bool> RunAsync(WorkflowActivityContext context, ChildResult r)
    {
        await client.RaiseEventAsync(r.ParentId, ParentWorkflow.EventName(r.Key), r.Result);
        return true;
    }
}
