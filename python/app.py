# Workaround for "a child workflow cannot be rerun":
# run each detached child workflow as an independent top-level workflow and have it raise an
# event on the parent when it is done. A top-level workflow can be rerun.
#
# Same business logic as the C# sample in ../csharp, with one difference:
# the Python SDK has no workflow-context call to start a detached workflow,
# so the parent starts each detached child workflow from an activity
# (StartDetachedChildActivity)
# that uses the workflow client.
import json
import threading
import time

import grpc
import dapr.ext.workflow as wf

wfr = wf.WorkflowRuntime()


def detached_child_instance_id(parent_id: str, key: str) -> str:
    return f'{parent_id}-{key}'


# Keyed by the unit of work, never by the instance ID: a rerun detached child workflow has a new ID.
def event_name(key: str) -> str:
    return f'detached-child-done-{key}'


# Parent: fan out / fan in over detached child workflows.
# Fan out: start one detached child workflow (top-level) per key, all in parallel.
# Fan in: wait for every detached child workflow to raise "detached-child-done-<key>"
# back on the parent,
# then combine the results in one activity.
@wfr.workflow(name='ParentWorkflow')
def parent_workflow(ctx: wf.DaprWorkflowContext, keys: list[str]):
    # Subscribe before starting the detached child workflows. Events that arrive early are buffered anyway.
    done = [ctx.wait_for_external_event(event_name(k)) for k in keys]

    # Fan out: start every detached child workflow at once.
    # Top-level, no parent link, so it can be rerun.
    # Explicit instance ID so the operator can find the detached child workflow.
    yield wf.when_all([
        ctx.call_activity(start_detached_child_activity, input={'parent_id': ctx.instance_id, 'key': k})
        for k in keys
    ])

    # Fan in: completes only when every detached child workflow has reported back.
    # A failed detached child workflow blocks this until it is rerun and reports.
    results = yield wf.when_all(done)

    summary = yield ctx.call_activity(aggregate_activity, input=results)
    return {'results': results, 'summary': summary}


# Detached child workflow: runs as an independent top-level workflow,
# then raises an event on the parent.
@wfr.workflow(name='DetachedChildWorkflow')
def detached_child_workflow(ctx: wf.DaprWorkflowContext, detached_child_input: dict):
    # If this throws, the detached child workflow fails and the parent is NOT notified:
    # it keeps waiting until someone reruns the detached child workflow.
    result = yield ctx.call_activity(work_activity, input=detached_child_input['key'])

    # Last step: tell the parent.
    yield ctx.call_activity(notify_parent_activity, input={**detached_child_input, 'result': result})
    return result


@wfr.activity(name='StartDetachedChildActivity')
def start_detached_child_activity(ctx: wf.WorkflowActivityContext, detached_child_input: dict) -> str:
    instance_id = detached_child_instance_id(detached_child_input['parent_id'], detached_child_input['key'])
    client = wf.DaprWorkflowClient()
    # Activities run at least once. If this one is retried, do not start the detached child workflow again:
    # an ID can be reused once its instance has finished, so a second start would rerun it.
    if client.get_workflow_state(instance_id, fetch_payloads=False) is None:
        try:
            client.schedule_new_workflow(detached_child_workflow, input=detached_child_input, instance_id=instance_id)
        except grpc.RpcError:
            if client.get_workflow_state(instance_id, fetch_payloads=False) is None:
                raise
    return instance_id


_failures_left = 1
_failures_lock = threading.Lock()


@wfr.activity(name='WorkActivity')
def work_activity(ctx: wf.WorkflowActivityContext, key: str) -> str:
    global _failures_left
    if key == 'b':
        with _failures_lock:
            _failures_left -= 1
            if _failures_left >= 0:
                raise RuntimeError('simulated failure')
    return f'{key} done'


@wfr.activity(name='NotifyParentActivity')
def notify_parent_activity(ctx: wf.WorkflowActivityContext, r: dict) -> bool:
    wf.DaprWorkflowClient().raise_workflow_event(r['parent_id'], event_name(r['key']), data=r['result'])
    return True


@wfr.activity(name='AggregateActivity')
def aggregate_activity(ctx: wf.WorkflowActivityContext, results: list[str]) -> str:
    return f'{len(results)} detached child workflows done: {", ".join(results)}'


def main():
    wfr.start()
    try:
        client = wf.DaprWorkflowClient()

        parent_id = client.schedule_new_workflow(parent_workflow, input=['a', 'b', 'c', 'd', 'e'])

        # The parent fans out to five detached child workflows that run in parallel.
        # Detached child workflow "b" fails on its first run (see work_activity). The others finish,
        # but the parent's fan-in keeps waiting for "b".
        failed_detached_child_id = detached_child_instance_id(parent_id, 'b')
        while True:
            time.sleep(0.5)
            detached_child = client.get_workflow_state(failed_detached_child_id)
            if detached_child is not None and detached_child.runtime_status == wf.WorkflowStatus.FAILED:
                break
        print(f'detached child workflow {failed_detached_child_id}: {detached_child.runtime_status.name}')
        print(f'parent {parent_id}: {client.get_workflow_state(parent_id).runtime_status.name}')

        # Rerun the failed detached child workflow from the TaskScheduled event of WorkActivity.
        # (The Python SDK numbers tasks from 1, the .NET SDK from 0, so look it up.)
        # The rerun gets a NEW instance ID, but its input still names the original
        # parent and key, so it unblocks the parent that is still waiting.
        event_id = next(
            e.event_id
            for e in client.get_workflow_history(failed_detached_child_id)
            if e.is_rerunnable and e.name == 'WorkActivity'
        )
        rerun_id = client.rerun_workflow_from_event(failed_detached_child_id, event_id)
        print(f'rerun detached child workflow as {rerun_id}')

        parent = client.wait_for_workflow_completion(parent_id, timeout_in_seconds=120)
        summary = json.loads(parent.serialized_output)['summary']
        print(f'parent {parent_id}: {parent.runtime_status.name}, output: {summary}')
    finally:
        wfr.shutdown()


if __name__ == '__main__':
    main()
