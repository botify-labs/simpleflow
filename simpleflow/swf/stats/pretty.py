from __future__ import annotations

import operator
from collections.abc import Sequence
from datetime import datetime
from functools import partial, wraps
from itertools import chain
from typing import TYPE_CHECKING, Any

from tabulate import tabulate

from simpleflow.history import History
from simpleflow.utils import json_dumps

from .base import WorkflowStats

if TYPE_CHECKING:
    from simpleflow.swf.mapper.models.workflow import WorkflowExecution


TEMPLATE = """
Workflow Execution {workflow_id}
Domain: {workflow_type.domain.name}
Workflow Type: {workflow_type.name}

{tag_list}

Total time = {total_time} seconds
"""

TIME_FORMAT = "%Y-%m-%d %H:%M"


def _show_tag_list(tag_list: list[str]) -> str:
    return "\n".join(f"{key.strip()}:\t{value.strip()}" for key, value in (keyval.split("=") for keyval in tag_list))


def _to_timestamp(date: datetime):
    return (date - datetime(1970, 1, 1)).total_seconds()


def tabular(
    values: Sequence[Sequence[Any]],
    headers: Sequence[str],
    tablefmt: str,
    floatfmt: str,
) -> str:
    return tabulate(
        values,
        headers=headers,
        tablefmt=tablefmt,
        floatfmt=floatfmt,
    )


def csv(values: Sequence[Sequence[Any]], headers: Sequence[str] | None, delimiter=",") -> str:
    import csv
    from io import StringIO

    data = StringIO()

    csv.writer(data, delimiter=delimiter).writerows(values)

    return data.getvalue()


def human(values: Sequence[Sequence[Any]], headers: Sequence[str]) -> str:
    return tabulate(
        [(str(k), str(v)) for k, v in zip(headers, values[0])],
        tablefmt="plain",
    )


def jsonify(values: Sequence[Sequence[Any]], headers: Sequence[str] | None) -> str:
    if headers:
        return json_dumps([dict(zip(headers, value)) for value in values])
    else:
        return json_dumps(values)


DEFAULT_FORMAT = partial(tabular, tablefmt="plain", floatfmt=".2f")
FORMATS = {
    "csv": csv,
    "tsv": partial(csv, delimiter="\t"),
    "tabular": DEFAULT_FORMAT,
    "human": human,
    "json": jsonify,
}


def get_timestamps(task: dict[str, Any]) -> tuple:
    last_state = task["state"]
    timestamp = task.get(last_state + "_timestamp")
    scheduled_timestamp = task.get("scheduled_timestamp", "")

    return last_state, timestamp, scheduled_timestamp


def get_task_timestamp(task: dict[str, Any]) -> datetime:
    # A signal has a plain timestamp, a child workflow not started yet only its initiation's.
    return task.get(task["state"] + "_timestamp") or task.get("timestamp") or task["initiated_event_timestamp"]


def get_name(task: dict[str, Any]) -> str | None:
    # A refused schedule only has its activity_type, a cancel request only the activity id.
    return task.get("name") or task.get("activity_type", {}).get("name") or task.get("id")


def info(workflow_execution: WorkflowExecution) -> tuple[Sequence, Sequence]:
    history = History(workflow_execution.history())
    history.parse()

    if history.tasks:
        first_event = history.tasks[0]
        first_timestamp = get_task_timestamp(first_event)
        last_event = history.tasks[-1]
        last_timestamp = get_task_timestamp(last_event)
        workflow_input = first_event.get("input")
    else:
        first_event = history.events[0]
        first_timestamp = first_event.timestamp
        last_event = history.events[-1]
        last_timestamp = last_event.timestamp
        workflow_input = first_event.input

    execution_time = (last_timestamp - first_timestamp).total_seconds()

    header = (
        "domain",
        "workflow_type.name",
        "workflow_type.version",
        "task_list",
        "workflow_id",
        "run_id",
        "tag_list",
        "execution_time",
        "input",
    )
    ex = workflow_execution
    rows = [
        (
            ex.domain.name,
            ex.workflow_type.name,
            ex.workflow_type.version,
            ex.task_list,
            ex.workflow_id,
            ex.run_id,
            ",".join(ex.tag_list),
            execution_time,
            workflow_input,
        )
    ]
    return header, rows


def profile(workflow_execution, nb_tasks=None):
    stats = WorkflowStats(History(workflow_execution.history()))

    header = (
        "Task",
        "Last State",
        "Scheduled",
        "Time Scheduled",
        "Start",
        "Time Running",
        "End",
        "Percentage of total time",
    )

    values = (
        (
            task,
            last_state,
            scheduled.strftime(TIME_FORMAT) if scheduled else None,
            (start - scheduled).total_seconds() if scheduled else None,
            start.strftime(TIME_FORMAT) if start else None,
            (end - start).total_seconds() if start else None,
            end.strftime(TIME_FORMAT) if end else None,
            percent,
        )
        for task, last_state, scheduled, start, end, timing, percent in (
            row for row in stats.get_timings_with_percentage() if row is not None
        )
    )
    rows = sorted(
        values,
        key=operator.itemgetter(5),
        reverse=True,
    )

    if nb_tasks:
        rows = rows[:nb_tasks]

    return header, rows


def status(workflow_execution, nb_tasks=None) -> tuple[Sequence, Sequence]:
    history = History(workflow_execution.history())
    history.parse()

    header = ["Tasks", "Last State", "Last State Time", "Scheduled Time"]
    rows = [(get_name(task), *get_timestamps(task)) for task in history.tasks[::-1]]
    if nb_tasks:
        rows = rows[:nb_tasks]

    return header, rows


def formatted(with_header: bool = False, fmt: callable = DEFAULT_FORMAT) -> callable:
    def formatter(func):
        @wraps(func)
        def wrapped(*args, **kwargs):
            header, rows = func(*args, **kwargs)
            return fmt(
                rows,
                headers=header if (with_header or fmt == human) else [],
            )

        return wrapped

    if isinstance(fmt, str):
        fmt = FORMATS[fmt]

    return formatter


def list_executions(
    workflow_executions: list[WorkflowExecution],
) -> tuple[Sequence, Sequence]:
    header = "Workflow ID", "Workflow Type", "Status"
    rows = [
        (
            execution.workflow_id,
            execution.workflow_type.name,
            execution.status,
        )
        for execution in workflow_executions
    ]

    return header, rows


def list_details(
    workflow_executions: list[WorkflowExecution],
) -> tuple[Sequence, Sequence]:
    header = (
        "Workflow ID",
        "Workflow Type",
        "Workflow Version",
        "Run ID",
        "Status",
        "Child Policy",
        "Close Status",
        "Start Timestamp",
        "Close Timestamp",
        "Cancel Requested",
        "Execution Timeout",
        "Input",
        "Tags",
        "Decision Tasks Timeout",
        "Parent Workflow ID",
        "Parent Run ID",
        "Cancel Requested",
    )
    rows = [
        (
            execution.workflow_id,
            execution.workflow_type.name,
            execution.workflow_type.version,
            execution.run_id,
            execution.status,
            execution.child_policy,
            execution.close_status,
            execution.start_timestamp,
            execution.close_timestamp,
            execution.cancel_requested,
            execution.execution_timeout,
            execution.input,
            execution.tag_list,
            execution.decision_tasks_timeout,
            execution.parent.get("workflowId"),
            execution.parent.get("runId"),
            execution.cancel_requested,
        )
        for execution in workflow_executions
    ]

    return header, rows


def get_task(
    workflow_execution: WorkflowExecution, task_id: str, details: bool = False
) -> tuple[list[str], list[list[Any]]]:
    history = History(workflow_execution.history())
    history.parse()
    task = history.activities[task_id]
    header = [
        "type",
        "id",
        "name",
        "version",
        "state",
        "timestamp",
        "input",
        "result",
        "reason",
    ]
    # TODO...
    if details:
        header.append("details")
    state = task["state"]
    activity_type = task.get("activity_type", {})
    rows = [
        [
            task["type"],
            task.get("id", task_id),
            task.get("name") or activity_type.get("name"),
            task.get("version") or activity_type.get("version"),
            state,
            task[state + "_timestamp"],
            task.get("input"),
            task.get("result"),  # Absent for failed tasks
            task.get("reason"),
        ]
    ]
    if details:
        rows[0].append(task.get("details"))
    return header, rows


def dump_history_to_json(history: History) -> str:
    history.parse()
    events: list[Sequence] = list(
        chain(
            history.activities.items(),
            history.child_workflows.items(),
        )
    )
    return jsonify(events, headers=None)
