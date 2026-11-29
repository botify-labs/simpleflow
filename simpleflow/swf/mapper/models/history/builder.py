from __future__ import annotations

from typing import TYPE_CHECKING, Any

import simpleflow.swf.mapper.models.event.workflow
from simpleflow.swf.mapper.models.event.factory import EventFactory
from simpleflow.utils import json_dumps

if TYPE_CHECKING:
    from simpleflow.swf.mapper.models.workflow import WorkflowType


DEFAULT_DECIDER_IDENTITY = "test_decider"
DEFAULT_WORKER_IDENTITY = "test_worker"
DEFAULT_REASON = "REASON"
DEFAULT_DETAILS = "DETAILS"


__all__ = ["History"]


FIRST_TIMESTAMP: float | None = None
LATEST_TIMESTAMP: float | None = None


def new_timestamp_string() -> float:
    import random
    from time import time

    global FIRST_TIMESTAMP
    global LATEST_TIMESTAMP

    if FIRST_TIMESTAMP is None:
        FIRST_TIMESTAMP = time()
        timestamp = FIRST_TIMESTAMP
        LATEST_TIMESTAMP = timestamp
    else:
        LATEST_TIMESTAMP += random.random() * 100
        timestamp = LATEST_TIMESTAMP

    return timestamp


CHILD_WORKFLOW_STATES = set(simpleflow.swf.mapper.models.event.workflow.CompiledChildWorkflowExecutionEvent.states)


class History(simpleflow.swf.mapper.models.History):
    """
    Helper class to build a history to simulate the execution of a workflow.

    """

    def __init__(self, workflow: WorkflowType, input: dict[str, Any] | None = None, tag_list: str | None = None):
        """
        Bootstrap a history with the first events added by SWF.

        :param workflow: workflow to simulate
        :type  workflow: declarative.Workflow
        :param input: JSON serializable dict
        :param tag_list: string of tags (beware not a list)

        """
        self._workflow = workflow
        self.events = [
            EventFactory(
                {
                    "eventId": 1,
                    "eventType": "WorkflowExecutionStarted",
                    "eventTimestamp": new_timestamp_string(),
                    "workflowExecutionStartedEventAttributes": {
                        "taskList": {
                            "name": workflow.task_list,
                        },
                        "parentInitiatedEventId": 0,
                        "taskStartToCloseTimeout": workflow.decision_tasks_timeout,
                        "childPolicy": "TERMINATE",
                        "executionStartToCloseTimeout": workflow.execution_timeout,
                        "input": json_dumps(input if input else {}),
                        "workflowType": {
                            "name": workflow.name,
                            "version": workflow.version,
                        },
                        "tagList": tag_list or getattr(workflow, "tag_list", None),
                    },
                }
            )
        ]
        self.add_decision_task_scheduled()
        self.add_decision_task_started(len(self.events))

    @property
    def last_id(self):
        return len(self.events)

    @property
    def next_id(self):
        return self.last_id + 1

    def add_decision_task(self, execution_context=None):
        if execution_context is None:
            execution_context = {}

        self.add_decision_task_scheduled()
        self.add_decision_task_started(scheduled=self.last_id)
        self.add_decision_task_completed(
            scheduled=self.last_id - 1,
            started=self.last_id,
            execution_context=execution_context,
        )

        return self

    def add_decision_task_scheduled(self):
        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "DecisionTaskScheduled",
                    "eventTimestamp": new_timestamp_string(),
                    "decisionTaskScheduledEventAttributes": {
                        "startToCloseTimeout": self._workflow.decision_tasks_timeout,
                        "taskList": {
                            "name": self._workflow.task_list,
                        },
                    },
                }
            )
        )

        return self

    def add_decision_task_started(self, scheduled=None):
        if scheduled is None:
            scheduled = self.last_id

        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "DecisionTaskStarted",
                    "eventTimestamp": new_timestamp_string(),
                    "decisionTaskStartedEventAttributes": {
                        "scheduledEventId": scheduled,
                        "identity": DEFAULT_DECIDER_IDENTITY,
                    },
                }
            )
        )

        return self

    def add_decision_task_completed(self, scheduled=None, started=None, execution_context=None):
        if scheduled is None:
            scheduled = self.last_id - 1

        if started is None:
            started = self.last_id

        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "DecisionTaskCompleted",
                    "eventTimestamp": new_timestamp_string(),
                    "decisionTaskCompletedEventAttributes": {
                        "startedEventId": started,
                        "scheduledEventId": scheduled,
                        "executionContext": (json_dumps(execution_context) if execution_context is not None else None),
                    },
                }
            )
        )

        return self

    def add_decision_task_timed_out(self, scheduled=None, started=None, timeout_type="START_TO_CLOSE"):
        if scheduled is None:
            scheduled = self.last_id - 1

        if started is None:
            started = self.last_id

        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "DecisionTaskTimedOut",
                    "eventTimestamp": new_timestamp_string(),
                    "decisionTaskTimedOutEventAttributes": {
                        "startedEventId": started,
                        "scheduledEventId": scheduled,
                        "timeoutType": timeout_type,
                    },
                }
            )
        )

        return self

    def add_activity_task_schedule_failed(self, activity_id, decision_id, activity_type, cause):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": 1386947268.527,
                    "eventType": "ScheduleActivityTaskFailed",
                    "scheduleActivityTaskFailedEventAttributes": {
                        "activityId": activity_id,
                        "activityType": activity_type.copy(),
                        "cause": cause,
                        "decisionTaskCompletedEventId": decision_id,
                    },
                }
            )
        )

        return self

    def add_activity_task_scheduled(self, activity, decision_id, activity_id=None, input=None, control=None):
        if control is None:
            control = {}

        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "ActivityTaskScheduled",
                    "eventTimestamp": new_timestamp_string(),
                    "activityTaskScheduledEventAttributes": {
                        "control": (json_dumps(control) if control is not None else None),
                        "taskList": {
                            "name": activity.task_list,
                        },
                        "scheduleToCloseTimeout": activity.task_schedule_to_close_timeout,
                        "activityType": {
                            "name": activity.name,
                            "version": activity.version,
                        },
                        "heartbeatTimeout": activity.task_heartbeat_timeout,
                        "activityId": (
                            activity_id if activity_id is not None else f"{activity.name}-{hash(activity.name)}"
                        ),
                        "scheduleToStartTimeout": activity.task_schedule_to_start_timeout,
                        "decisionTaskCompletedEventId": decision_id,
                        "input": json_dumps(input if input is not None else {}),
                        "startToCloseTimeout": activity.task_start_to_close_timeout,
                    },
                }
            )
        )

        return self

    def add_activity_task_started(self, scheduled):
        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "ActivityTaskStarted",
                    "eventTimestamp": new_timestamp_string(),
                    "activityTaskStartedEventAttributes": {
                        "scheduledEventId": scheduled,
                        "identity": DEFAULT_WORKER_IDENTITY,
                    },
                }
            )
        )

        return self

    def add_activity_task_completed(self, scheduled, started, result=None):
        self.events.append(
            EventFactory(
                {
                    "eventId": len(self.events) + 1,
                    "eventType": "ActivityTaskCompleted",
                    "eventTimestamp": new_timestamp_string(),
                    "activityTaskCompletedEventAttributes": {
                        "startedEventId": started,
                        "scheduledEventId": scheduled,
                        "result": json_dumps(result) if result is not None else None,
                    },
                }
            )
        )

        return self

    def add_activity_task_failed(
        self,
        scheduled=None,
        started=None,
        reason=DEFAULT_REASON,
        details=DEFAULT_DETAILS,
    ):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventType": "ActivityTaskFailed",
                    "eventTimestamp": new_timestamp_string(),
                    "activityTaskFailedEventAttributes": {
                        "reason": reason,
                        "details": details,
                        "scheduledEventId": (scheduled if scheduled is not None else self.last_id - 1),
                        "startedEventId": (started if started is not None else self.last_id),
                    },
                }
            )
        )

        return self

    def add_activity_task_timed_out(self, timeout_type, scheduled=None, started=None):
        if scheduled is None:
            scheduled = self.last_id - 1

        if started is None:
            started = self.last_id

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ActivityTaskTimedOut",
                    "activityTaskTimedOutEventAttributes": {
                        "scheduledEventId": scheduled,
                        "startedEventId": started,
                        "timeoutType": timeout_type,
                    },
                }
            )
        )

    def add_activity_task_cancel_requested(self, activity_id, decision_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ActivityTaskCancelRequested",
                    "activityTaskCancelRequestedEventAttributes": {
                        "activityId": activity_id,
                        "decisionTaskCompletedEventId": decision_id,
                    },
                }
            )
        )

        return self

    def add_activity_task_canceled(self, scheduled, started=None, cancel_requested=None, details=None):
        d = {"scheduledEventId": scheduled}
        if started is not None:
            d["startedEventId"] = started
        if cancel_requested is not None:
            d["latestCancelRequestedEventId"] = cancel_requested
        if details is not None:
            d["details"] = details
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ActivityTaskCanceled",
                    "activityTaskCanceledEventAttributes": d,
                }
            )
        )

        return self

    def add_activity_task(
        self,
        activity,
        decision_id,
        last_state="completed",
        activity_id=None,
        input=None,
        control=None,
        result=None,
        reason=DEFAULT_REASON,
        details=DEFAULT_DETAILS,
        activity_type=None,
        cause=None,
        timeout_type="START_TO_CLOSE",
    ):
        self.add_activity_task_scheduled(activity, decision_id, activity_id, input, control)
        if last_state == "scheduled":
            return self

        if last_state == "schedule_failed":
            self.add_activity_task_schedule_failed(activity_id, decision_id, activity_type, cause)
            return self

        scheduled_id = self.last_id
        self.add_activity_task_started(scheduled=scheduled_id)
        if last_state == "started":
            return self

        started_id = self.last_id
        if last_state == "completed":
            self.add_activity_task_completed(scheduled=scheduled_id, started=started_id, result=result)
        elif last_state == "failed":
            self.add_activity_task_failed(
                scheduled=scheduled_id,
                started=started_id,
                reason=reason,
                details=details,
            )
        elif last_state == "timed_out":
            self.add_activity_task_timed_out(scheduled=scheduled_id, started=started_id, timeout_type=timeout_type)
        else:
            raise ValueError(f"last state {last_state} is not supported")

        return self

    def add_child_workflow_start_initiated(
        self,
        workflow,
        workflow_id=None,
        task_list=None,
        input=None,
        control=None,
        tag_list=None,
        task_start_to_close_timeout=0,
    ):
        if control is None:
            control = {}

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventType": "StartChildWorkflowExecutionInitiated",
                    "eventTimestamp": new_timestamp_string(),
                    "startChildWorkflowExecutionInitiatedEventAttributes": {
                        "control": json_dumps(control),
                        "childPolicy": "TERMINATE",
                        "decisionTaskCompletedEventId": 76,
                        "executionStartToCloseTimeout": "432000",
                        "input": json_dumps(input) if input is not None else "{}",
                        "tagList": tag_list,
                        "taskList": {"name": task_list},
                        "taskStartToCloseTimeout": task_start_to_close_timeout,
                        "workflowId": workflow_id,
                        "workflowType": {
                            "name": workflow.name,
                            "version": workflow.version,
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_start_failed(self, workflow, workflow_id, cause, decision_id=0, initiated_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventType": "StartChildWorkflowExecutionFailed",
                    "eventTimestamp": new_timestamp_string(),
                    "startChildWorkflowExecutionFailedEventAttributes": {
                        "cause": cause,
                        "decisionTaskCompletedEventId": decision_id,
                        "initiatedEventId": initiated_id,
                        "workflowId": workflow_id,
                        "workflowType": {
                            "name": workflow.name,
                            "version": workflow.version,
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_started(self, initiated_id):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        timestamp = new_timestamp_string()
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": timestamp,
                    "eventType": "ChildWorkflowExecutionStarted",
                    "childWorkflowExecutionStartedEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "workflowExecution": {
                            "runId": timestamp,
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_completed(self, initiated_id, started_id, result=None):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        started_event = self.events[started_id - 1]
        workflow_execution = started_event.workflow_execution

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ChildWorkflowExecutionCompleted",
                    "childWorkflowExecutionCompletedEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "result": result,
                        "startedEventId": started_id,
                        "workflowExecution": {
                            "runId": workflow_execution["runId"],
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_failed(self, initiated_id, started_id, reason=None, details=None):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        started_event = self.events[started_id - 1]
        workflow_execution = started_event.workflow_execution

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ChildWorkflowExecutionFailed",
                    "childWorkflowExecutionFailedEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "startedEventId": started_id,
                        "reason": reason,
                        "details": details,
                        "workflowExecution": {
                            "runId": workflow_execution["runId"],
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_timed_out(self, initiated_id, started_id, timeout_type):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        started_event = self.events[started_id - 1]
        workflow_execution = started_event.workflow_execution

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ChildWorkflowExecutionTimedOut",
                    "childWorkflowExecutionTimedOutEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "startedEventId": started_id,
                        "timeoutType": timeout_type,
                        "workflowExecution": {
                            "runId": workflow_execution["runId"],
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_canceled(self, initiated_id, started_id):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        started_event = self.events[started_id - 1]
        workflow_execution = started_event.workflow_execution

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ChildWorkflowExecutionCanceled",
                    "childWorkflowExecutionCanceledEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "startedEventId": started_id,
                        "workflowExecution": {
                            "runId": workflow_execution["runId"],
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow_terminated(self, initiated_id, started_id):
        initiated_event = self.events[initiated_id - 1]
        workflow_id = initiated_event.workflow_id
        workflow_type = initiated_event.workflow_type

        started_event = self.events[started_id - 1]
        workflow_execution = started_event.workflow_execution

        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ChildWorkflowExecutionTerminated",
                    "childWorkflowExecutionTerminatedEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "startedEventId": started_id,
                        "workflowExecution": {
                            "runId": workflow_execution["runId"],
                            "workflowId": workflow_id,
                        },
                        "workflowType": {
                            "name": workflow_type["name"],
                            "version": workflow_type["version"],
                        },
                    },
                }
            )
        )

        return self

    def add_child_workflow(
        self,
        workflow,
        last_state="completed",
        workflow_id=None,
        task_list=None,
        input=None,
        result=None,
        control=None,
    ):
        self.add_child_workflow_start_initiated(
            workflow,
            workflow_id=workflow_id,
            task_list=task_list,
            input=input,
            control=control,
        )

        if last_state not in CHILD_WORKFLOW_STATES:
            raise ValueError(f'last_state "{last_state}" not supported for a child workflow')

        if last_state == "start_initiated":
            return self

        initiated_id = self.last_id
        self.add_child_workflow_started(initiated_id)
        if last_state == "started":
            return self

        started_id = self.last_id
        if last_state == "completed":
            self.add_child_workflow_completed(initiated_id, started_id, result=result)
        elif last_state == "failed":
            self.add_child_workflow_failed(initiated_id, started_id)
        elif last_state == "timed_out":
            self.add_child_workflow_timed_out(
                initiated_id,
                started_id,
                "START_TO_CLOSE",
            )
        elif last_state == "canceled":
            self.add_child_workflow_canceled(
                initiated_id,
                started_id,
            )
        elif last_state == "terminated":
            self.add_child_workflow_terminated(
                initiated_id,
                started_id,
            )

        return self

    def add_request_cancel(self, cause=None, external_event_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "WorkflowExecutionCancelRequested",
                    "workflowExecutionCancelRequestedEventAttributes": {
                        "externalInitiatedEventId": external_event_id,
                        "cause": cause,
                    },
                }
            )
        )

        return self

    def add_workflow_execution_canceled(self, decision_id=0, details=None):
        d = {"decisionTaskCompletedEventId": decision_id}
        if details is not None:
            d["details"] = details
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "WorkflowExecutionCanceled",
                    "workflowExecutionCanceledEventAttributes": d,
                }
            )
        )

        return self

    def add_signal(self, name, input=None, external_event_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "WorkflowExecutionSignaled",
                    "workflowExecutionSignaledEventAttributes": {
                        "externalInitiatedEventId": external_event_id,
                        "input": json_dumps(input) if input is not None else "{}",
                        "signalName": name,
                    },
                }
            )
        )

        return self

    def add_signal_execution_initiated(
        self, workflow_id, signal_name, input=None, run_id=None, control=None, decision_id=0
    ):
        d = {
            "decisionTaskCompletedEventId": decision_id,
            "input": json_dumps(input) if input is not None else "{}",
            "signalName": signal_name,
            "workflowId": workflow_id,
        }
        if run_id is not None:
            d["runId"] = run_id
        if control is not None:
            d["control"] = json_dumps(control)
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "SignalExternalWorkflowExecutionInitiated",
                    "signalExternalWorkflowExecutionInitiatedEventAttributes": d,
                }
            )
        )
        return self

    def add_external_workflow_signaled(self, initiated_id, workflow_id, run_id):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "ExternalWorkflowExecutionSignaled",
                    "externalWorkflowExecutionSignaledEventAttributes": {
                        "initiatedEventId": initiated_id,
                        "workflowExecution": {"workflowId": workflow_id, "runId": run_id},
                    },
                }
            )
        )
        return self

    def add_signal_execution_failed(self, initiated_id, workflow_id, cause, run_id=None, decision_id=0):
        d = {
            "cause": cause,
            "decisionTaskCompletedEventId": decision_id,
            "initiatedEventId": initiated_id,
            "workflowId": workflow_id,
        }
        if run_id is not None:
            d["runId"] = run_id
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "SignalExternalWorkflowExecutionFailed",
                    "signalExternalWorkflowExecutionFailedEventAttributes": d,
                }
            )
        )
        return self

    def add_marker(self, name, details=None):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "MarkerRecorded",
                    "markerRecordedEventAttributes": {
                        "details": json_dumps(details) if details is not None else "{}",
                        "markerName": name,
                    },
                }
            )
        )

        return self

    def add_marker_record_failed(self, name, cause="OPERATION_NOT_PERMITTED", decision_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "RecordMarkerFailed",
                    "recordMarkerFailedEventAttributes": {
                        "cause": cause,
                        "decisionTaskCompletedEventId": decision_id,
                        "markerName": name,
                    },
                }
            )
        )

        return self

    def add_timer_started(self, timer_id, timeout, control=None, decision_id=0):
        d = {
            "decisionTaskCompletedEventId": decision_id,
            "startToFireTimeout": str(timeout),
            "timerId": timer_id,
        }
        if control is not None:
            d["control"] = json_dumps(control)
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "TimerStarted",
                    "timerStartedEventAttributes": d,
                }
            )
        )
        return self

    def add_timer_fired(self, timer_id, started_timer_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "TimerFired",
                    "timerFiredEventAttributes": {
                        "timerId": timer_id,
                        "startedEventId": started_timer_id,
                    },
                }
            )
        )
        return self

    def add_timer_start_failed(self, timer_id, cause, decision_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "StartTimerFailed",
                    "startTimerFailedEventAttributes": {
                        "timerId": timer_id,
                        "cause": cause,
                        "decisionTaskCompletedEventId": decision_id,
                    },
                }
            )
        )
        return self

    def add_timer_cancel_failed(self, timer_id, cause, decision_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "CancelTimerFailed",
                    "cancelTimerFailedEventAttributes": {
                        "timerId": timer_id,
                        "cause": cause,
                        "decisionTaskCompletedEventId": decision_id,
                    },
                }
            )
        )
        return self

    def add_timer_canceled(self, timer_id, started_timer_id=0, decision_id=0):
        self.events.append(
            EventFactory(
                {
                    "eventId": self.next_id,
                    "eventTimestamp": new_timestamp_string(),
                    "eventType": "TimerCanceled",
                    "timerCanceledEventAttributes": {
                        "timerId": timer_id,
                        "startedEventId": started_timer_id,
                        "decisionTaskCompletedEventId": decision_id,
                    },
                }
            )
        )
        return self
