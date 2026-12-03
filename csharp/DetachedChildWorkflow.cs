using Dapr.Workflow;

public record DetachedChildInput(string ParentId, string Key);
public record DetachedChildResult(string ParentId, string Key, string Result);

// Detached child workflow: runs as an independent top-level workflow,
// then raises an event on the parent.
public sealed class DetachedChildWorkflow : Workflow<DetachedChildInput, string>
{
    public static string InstanceIdFor(string parentId, string key) => $"{parentId}-{key}";

    public override async Task<string> RunAsync(WorkflowContext context, DetachedChildInput input)
    {
        // If this throws, the detached child workflow fails and the parent is NOT notified:
        // it keeps waiting until someone reruns the detached child workflow.
        var result = await context.CallActivityAsync<string>(nameof(WorkActivity), input.Key);

        // Last step: tell the parent. An activity + client is used because the
        // Dapr runtime does not deliver WorkflowContext.SendEvent.
        await context.CallActivityAsync(nameof(NotifyParentActivity), new DetachedChildResult(input.ParentId, input.Key, result));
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

public sealed class NotifyParentActivity(DaprWorkflowClient client) : WorkflowActivity<DetachedChildResult, bool>
{
    public override async Task<bool> RunAsync(WorkflowActivityContext context, DetachedChildResult r)
    {
        await client.RaiseEventAsync(r.ParentId, ParentWorkflow.EventName(r.Key), r.Result);
        return true;
    }
}
