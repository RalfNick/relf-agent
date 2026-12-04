"""Register DAG forks without rewriting the published Coding worker inventory."""

from .temporal_absolute_deadlines import CHILD_WORKFLOW as DEADLINE_CHILD_WORKFLOW
from .temporal_absolute_deadlines import PARENT_WORKFLOW as DEADLINE_PARENT_WORKFLOW
from .temporal_absolute_deadlines import WORKFLOW as DEADLINE_WORKFLOW
from .temporal_absolute_deadlines import registered as deadline_registered
from .temporal_deployment_checkpoint_fork import PUBLIC_WORKFLOW
from .temporal_deployment_checkpoint_fork import supported as public_forks
from .temporal_graph_fork import DAG_WORKFLOW, _supported_release
from .temporal_parent_state import PARENT_WORKFLOW_NAME
from .temporal_session_checkpoint_fork import CHILD_WORKFLOW, COORDINATOR_WORKFLOW
from .temporal_session_checkpoint_fork import supported as session_forks
from .temporal_state import WORKFLOW_NAME


def build_temporal_worker(
    client, *, task_queue, runtime, release=None, activity_owner=None, **worker_options
):
    """Build a worker and register DAG forks for supported scoped releases."""
    from .temporal import build_temporal_worker as build
    from .temporal_activities import TemporalRuntime

    if isinstance(runtime, TemporalRuntime):
        manifest = runtime.manifest if release is None else release
        public = public_forks(manifest)
        session = session_forks(manifest, base=True)
        if public or session or _supported_release(manifest, base=True):
            try:
                from temporalio.plugin import SimplePlugin
            except ImportError:
                pass  # Existing workers also support SDKs without the plugin API.
            else:
                from .temporal_graph_fork_workflow import (
                    TemporalDAGForkWorkflow,
                    TemporalDeploymentForkWorkflow,
                    TemporalSessionCheckpointForkWorkflow,
                )

                workflows = []
                if public or _supported_release(manifest, base=True):
                    workflows.append(
                        TemporalDeploymentForkWorkflow if public else TemporalDAGForkWorkflow
                    )
                if session:
                    from .temporal_session_workflow import TemporalSessionCheckpointCoordinator

                    workflows.extend(
                        (
                            TemporalSessionCheckpointCoordinator,
                            TemporalSessionCheckpointForkWorkflow,
                        )
                    )
                worker_options["plugins"] = [
                    *worker_options.get("plugins", ()),
                    SimplePlugin("relf-dag-fork", workflows=workflows),
                ]
    if isinstance(runtime, TemporalRuntime) and (
        deadline_registered(manifest)
        or deadline_registered(manifest, public=True)
        and not deadline_registered(manifest, coding=True)
    ):
        from temporalio.plugin import SimplePlugin

        from .temporal_absolute_deadline_workflow import (
            TemporalAbsoluteDeadlineChildWorkflow,
            TemporalAbsoluteDeadlineParentWorkflow,
            TemporalAbsoluteDeadlineWorkflow,
        )
        from .temporal_deadline_routing import DeadlineChildRouting

        worker_options["plugins"] = [
            *worker_options.get("plugins", ()),
            SimplePlugin(
                "relf-absolute-deadline",
                workflows=[
                    TemporalAbsoluteDeadlineWorkflow,
                    TemporalAbsoluteDeadlineParentWorkflow,
                    TemporalAbsoluteDeadlineChildWorkflow,
                ],
                interceptors=[DeadlineChildRouting()],
            ),
        ]
    if isinstance(runtime, TemporalRuntime) and deadline_registered(manifest, coding=True):
        from temporalio.plugin import SimplePlugin

        from .temporal_absolute_deadline_workflow import (
            TemporalCodingDeadlineParentWorkflow,
            TemporalCodingDeadlineWorkflow,
        )
        from .temporal_deadline_routing import DeadlineChildRouting
        from .temporal_parent_workflow import TemporalParentWorkflow
        from .temporal_workflow import TemporalRunWorkflow

        variants = {
            TemporalParentWorkflow: TemporalCodingDeadlineParentWorkflow,
            TemporalRunWorkflow: TemporalCodingDeadlineWorkflow,
        }

        def deadline_workflows(workflows):
            return [variants.get(item, item) for item in workflows]

        worker_options["plugins"] = [
            *worker_options.get("plugins", ()),
            SimplePlugin(
                "relf-coding-absolute-deadline",
                workflows=deadline_workflows,
                interceptors=[DeadlineChildRouting()],
            ),
        ]
    return build(
        client,
        task_queue=task_queue,
        runtime=runtime,
        release=release,
        activity_owner=activity_owner,
        **worker_options,
    )


async def replay_temporal_history(history, *, namespace=None):
    """Replay the original History using its recorded Workflow type."""
    from .temporal import _workflow_runner
    from .temporal import replay_temporal_history as replay

    start = (
        history.events[0].workflow_execution_started_event_attributes if history.events else None
    )
    if start is None or start.workflow_type.name not in {
        DAG_WORKFLOW,
        PUBLIC_WORKFLOW,
        CHILD_WORKFLOW,
        COORDINATOR_WORKFLOW,
        DEADLINE_WORKFLOW,
        DEADLINE_PARENT_WORKFLOW,
        DEADLINE_CHILD_WORKFLOW,
        WORKFLOW_NAME,
        PARENT_WORKFLOW_NAME,
    }:
        return await replay(history, namespace=namespace)

    from temporalio.worker import Replayer

    from .temporal_absolute_deadline_workflow import (
        TemporalAbsoluteDeadlineChildWorkflow,
        TemporalAbsoluteDeadlineParentWorkflow,
        TemporalAbsoluteDeadlineWorkflow,
        TemporalCodingDeadlineParentWorkflow,
        TemporalCodingDeadlineWorkflow,
    )
    from .temporal_deadline_routing import DeadlineChildRouting
    from .temporal_graph_fork_workflow import (
        TemporalDAGForkWorkflow,
        TemporalDeploymentForkWorkflow,
        TemporalSessionCheckpointForkWorkflow,
    )
    from .temporal_session_workflow import TemporalSessionCheckpointCoordinator
    from .temporal_state import text

    options = {}
    if namespace is not None:
        text(namespace, "Original Temporal namespace")
        options["namespace"] = namespace
    await Replayer(
        workflows=[
            {
                PUBLIC_WORKFLOW: TemporalDeploymentForkWorkflow,
                DAG_WORKFLOW: TemporalDAGForkWorkflow,
                CHILD_WORKFLOW: TemporalSessionCheckpointForkWorkflow,
                COORDINATOR_WORKFLOW: TemporalSessionCheckpointCoordinator,
                DEADLINE_WORKFLOW: TemporalAbsoluteDeadlineWorkflow,
                DEADLINE_PARENT_WORKFLOW: TemporalAbsoluteDeadlineParentWorkflow,
                DEADLINE_CHILD_WORKFLOW: TemporalAbsoluteDeadlineChildWorkflow,
                WORKFLOW_NAME: TemporalCodingDeadlineWorkflow,
                PARENT_WORKFLOW_NAME: TemporalCodingDeadlineParentWorkflow,
            }[start.workflow_type.name]
        ],
        workflow_runner=_workflow_runner(replay_task_queue=start.task_queue.name),
        interceptors=[DeadlineChildRouting()]
        if start.workflow_type.name in {DEADLINE_PARENT_WORKFLOW, PARENT_WORKFLOW_NAME}
        else (),
        **options,
    ).replay_workflow(history)
