from __future__ import annotations

import re
import unittest
from typing import ClassVar
from unittest import mock

from simpleflow import activity, exceptions, format, futures
from simpleflow.canvas import Group
from simpleflow.history import History
from simpleflow.swf.executor import Executor
from simpleflow.swf.mapper.models.history import builder
from simpleflow.swf.mapper.responses import Response
from simpleflow.task import ActivityTask, ChildWorkflowTask
from tests.data.activities import increment, raise_on_failure
from tests.data.constants import DEFAULT_VERSION, DOMAIN
from tests.data.workflows import BaseTestWorkflow
from tests.utils import MockSWFTestCase


@activity.with_attributes(task_priority=32)
def increment_high_priority(self, x):
    return x + 1


class ExampleWorkflow(BaseTestWorkflow):
    """
    Example workflow definition used in tests below.
    """

    @property
    def task_priority(self):
        """
        Sets a default task priority as a dynamic value. We could also have used
        task_priority = <num> on the class directly.
        """
        return 12

    def run(self):
        a = self.submit(increment, 3)
        b = self.submit(increment, 3, __priority=5)
        c = self.submit(increment, 3, __priority=None)
        d = self.submit(increment_high_priority, 3)
        e = self.submit(increment_high_priority, 3, __priority=30)
        futures.wait(a, b, c, d, e)


class TestSimpleflowSwfExecutor(MockSWFTestCase):
    def test_submit_resolves_priority(self):
        self.start_workflow_execution()
        decisions = self.build_decisions(ExampleWorkflow).decisions

        assert len(decisions) == 5

        def get_task_priority(decision):
            return decision["scheduleActivityTaskDecisionAttributes"].get("taskPriority")

        # default priority for the whole workflow
        assert get_task_priority(decisions[0]) == "12"

        # priority passed explicitly
        assert get_task_priority(decisions[1]) == "5"

        # priority == None
        assert get_task_priority(decisions[2]) is None

        # priority set at decorator level
        assert get_task_priority(decisions[3]) == "32"

        # priority set at decorator level but overridden in self.submit()
        assert get_task_priority(decisions[4]) == "30"


class StartTimerWorkflow(BaseTestWorkflow):
    future = None

    def run(self):
        type(self).future = self.submit(self.start_timer("a_timer", 10))


class CancelTimerWorkflow(BaseTestWorkflow):
    future = None

    def run(self):
        type(self).future = self.submit(self.cancel_timer("a_timer"))


class RetryLaterWorkflow(BaseTestWorkflow):
    def run(self):
        futures.wait(self.submit(raise_on_failure))

    def on_task_failure(self, failure_context):
        return failure_context.decide_retry(retry_wait_timeout=30)


def replay_decisions(workflow, history):
    return Executor(DOMAIN, workflow).replay(Response(history=history, execution=None)).decisions


RETRIED_ACTIVITY_ID = "activity-tests.data.activities.raise_on_failure-1"


def history_with_a_refused_retry_timer(cause, earlier_retries):
    history = builder.History(RetryLaterWorkflow, input={})
    history.add_decision_task_completed()
    for attempt in range(earlier_retries + 1):
        history.add_activity_task(
            raise_on_failure, decision_id=history.last_id, last_state="failed", activity_id=RETRIED_ACTIVITY_ID
        )
        history.add_decision_task()
        (retry_timer,) = replay_decisions(RetryLaterWorkflow, history)
        assert retry_timer["decisionType"] == "StartTimer"
        timer_id = retry_timer["startTimerDecisionAttributes"]["timerId"]
        if attempt < earlier_retries:
            history.add_timer_started(timer_id, 30, decision_id=history.last_id)
            history.add_timer_fired(timer_id)
            history.add_decision_task()
    history.add_timer_start_failed(timer_id, cause, decision_id=history.last_id)
    history.add_decision_task_scheduled()
    history.add_decision_task_started()
    return history, retry_timer


class TestCaseNotNeedingDomain(unittest.TestCase):
    def test_a_retry_timer_refused_for_rate_is_started_again(self):
        for earlier_retries in (0, 1):
            with self.subTest(earlier_retries=earlier_retries):
                history, retry_timer = history_with_a_refused_retry_timer(
                    "TIMER_CREATION_RATE_EXCEEDED", earlier_retries
                )

                assert replay_decisions(RetryLaterWorkflow, history) == [retry_timer]

                timer_id = retry_timer["startTimerDecisionAttributes"]["timerId"]
                history.add_decision_task_completed()
                history.add_timer_started(timer_id, 30, decision_id=history.last_id)
                history.add_timer_fired(timer_id)
                history.add_decision_task_scheduled()
                history.add_decision_task_started()

                (decision,) = replay_decisions(RetryLaterWorkflow, history)
                assert decision["decisionType"] == "ScheduleActivityTask"
                assert decision["scheduleActivityTaskDecisionAttributes"]["activityId"] == RETRIED_ACTIVITY_ID

    def test_a_retry_timer_refused_for_too_many_open_timers_waits_for_the_next_decision(self):
        for earlier_retries in (0, 1):
            with self.subTest(earlier_retries=earlier_retries):
                history, retry_timer = history_with_a_refused_retry_timer("OPEN_TIMERS_LIMIT_EXCEEDED", earlier_retries)

                assert replay_decisions(RetryLaterWorkflow, history) == []

                history.add_decision_task_timed_out()
                history.add_decision_task_scheduled()
                history.add_decision_task_started()

                assert replay_decisions(RetryLaterWorkflow, history) == []

                wake_up(history)

                assert replay_decisions(RetryLaterWorkflow, history) == [retry_timer]

    def test_a_retry_timer_refused_for_good_fails_the_task(self):
        for earlier_retries in (0, 1):
            with self.subTest(earlier_retries=earlier_retries):
                history, _ = history_with_a_refused_retry_timer("OPERATION_NOT_PERMITTED", earlier_retries)

                (decision,) = replay_decisions(RetryLaterWorkflow, history)

                assert decision["decisionType"] == "FailWorkflowExecution"
                reason = decision["failWorkflowExecutionDecisionAttributes"]["reason"]
                assert reason == (
                    "Workflow execution error in activity-tests.data.activities.raise_on_failure:"
                    ' "OPERATION_NOT_PERMITTED"'
                )

    def test_a_refused_timer_start_replays_as_a_failed_future(self):
        history = builder.History(StartTimerWorkflow, input={})
        history.add_timer_start_failed("a_timer", "TIMER_CREATION_RATE_EXCEEDED", decision_id=2)

        StartTimerWorkflow.future = None
        executor = Executor(DOMAIN, StartTimerWorkflow)
        executor.replay(Response(history=history, execution=None))

        future = StartTimerWorkflow.future
        assert future is not None
        assert future.finished
        assert isinstance(future.exception, exceptions.TaskFailed)
        assert future.exception.name == "a_timer"
        assert future.exception.reason == "TIMER_CREATION_RATE_EXCEEDED"

    def test_a_failed_timer_cancel_replays_as_a_failed_future(self):
        history = builder.History(CancelTimerWorkflow, input={})
        history.add_timer_started("a_timer", 10, decision_id=2)
        history.add_timer_cancel_failed("a_timer", "TIMER_ID_UNKNOWN", decision_id=5)

        CancelTimerWorkflow.future = None
        executor = Executor(DOMAIN, CancelTimerWorkflow)
        executor.replay(Response(history=history, execution=None))

        future = CancelTimerWorkflow.future
        assert future is not None
        assert future.finished
        assert isinstance(future.exception, exceptions.TaskFailed)
        assert future.exception.name == "a_timer"
        assert future.exception.reason == "TIMER_ID_UNKNOWN"

    def test_a_timer_cancel_refused_after_the_fire_keeps_the_timer_fired(self):
        history = builder.History(CancelTimerWorkflow, input={})
        history.add_timer_started("a_timer", 10, decision_id=2)
        history.add_timer_fired("a_timer")
        history.add_decision_task()
        history.add_timer_cancel_failed("a_timer", "TIMER_ID_UNKNOWN", decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        for workflow in (StartTimerWorkflow, CancelTimerWorkflow):
            with self.subTest(workflow=workflow.__name__):
                workflow.future = None
                executor = Executor(DOMAIN, workflow)
                decisions = executor.replay(Response(history=history, execution=None)).decisions

                assert [d["decisionType"] for d in decisions] == ["CompleteWorkflowExecution"]
                future = workflow.future
                assert future.finished
                assert future.exception is None
                timer = executor.get_event_details("timer", "a_timer")
                assert timer["state"] == "fired"
                assert timer["cancel_failed_cause"] == "TIMER_ID_UNKNOWN"
                assert "cause" not in timer

    def test_a_second_timer_cancel_refused_keeps_the_timer_canceled(self):
        history = builder.History(StartTimerWorkflow, input={})
        history.add_timer_started("a_timer", 10, decision_id=2)
        history.add_decision_task()
        history.add_timer_canceled("a_timer", decision_id=history.last_id)
        history.add_timer_cancel_failed("a_timer", "TIMER_ID_UNKNOWN", decision_id=history.last_id - 1)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        StartTimerWorkflow.future = None
        executor = Executor(DOMAIN, StartTimerWorkflow)
        executor.replay(Response(history=history, execution=None))

        assert StartTimerWorkflow.future.cancelled
        assert executor.get_event_details("timer", "a_timer")["state"] == "canceled"

    def test_a_timer_cancel_refused_after_a_refused_start_keeps_the_start_failure(self):
        history = builder.History(StartTimerWorkflow, input={})
        history.add_timer_start_failed("a_timer", "OPEN_TIMERS_LIMIT_EXCEEDED", decision_id=2)
        history.add_decision_task()
        history.add_timer_cancel_failed("a_timer", "TIMER_ID_UNKNOWN", decision_id=history.last_id)

        executor = Executor(DOMAIN, StartTimerWorkflow)
        executor.replay(Response(history=history, execution=None))

        timer = executor.get_event_details("timer", "a_timer")
        assert timer["state"] == "start_failed"
        assert timer["cause"] == "OPEN_TIMERS_LIMIT_EXCEEDED"
        assert timer["cancel_failed_cause"] == "TIMER_ID_UNKNOWN"

    def test_get_event_details(self):
        history = builder.History(ExampleWorkflow, input={})
        signal_input = {"x": 42, "foo": "bar", "__propagate": False}
        marker_details = {"baz": "bae"}
        history.add_signal("a_signal", signal_input)
        history.add_marker("a_marker", marker_details)
        history.add_timer_started("a_timer", 1, decision_id=2)
        history.add_timer_fired("a_timer")

        executor = Executor(DOMAIN, ExampleWorkflow)
        executor.replay(Response(history=history, execution=None))

        details = executor.get_event_details("signal", "a_signal")
        del details["timestamp"]
        assert details == {
            "type": "signal",
            "state": "signaled",
            "name": "a_signal",
            "input": signal_input,
            "event_id": 4,
            "external_initiated_event_id": 0,
            "external_run_id": None,
            "external_workflow_id": None,
        }

        details = executor.get_event_details("signal", "another_signal")
        assert details is None

        details = executor.get_event_details("marker", "a_marker")
        del details["timestamp"]
        assert details == {
            "type": "marker",
            "state": "recorded",
            "name": "a_marker",
            "details": marker_details,
            "event_id": 5,
        }
        details = executor.get_event_details("marker", "another_marker")
        assert details is None

        details = executor.get_event_details("timer", "a_timer")
        del details["started_event_timestamp"]
        del details["fired_event_timestamp"]
        assert details == {
            "type": "timer",
            "state": "fired",
            "id": "a_timer",
            "decision_task_completed_event_id": 2,
            "start_to_fire_timeout": 1,
            "started_event_id": 6,
            "fired_event_id": 7,
            "control": None,
        }
        details = executor.get_event_details("timer", "another_timer")
        assert details is None


class SendSignalWorkflow(BaseTestWorkflow):
    future = None

    def run(self):
        type(self).future = self.submit(self.signal("a_signal", workflow_id="target-wf", run_id="target-run"))
        futures.wait(type(self).future)


class SignalItselfWorkflow(BaseTestWorkflow):
    future = None
    target = None

    def run(self):
        type(self).future = self.submit(self.signal("a_signal", **(type(self).target or {})))
        futures.wait(type(self).future)


class PropagateSignalsWorkflow(BaseTestWorkflow):
    def run(self):
        pass


def signal_decisions(decisions):
    return [d for d in decisions if d["decisionType"] == "SignalExternalWorkflowExecution"]


class TestSentSignalReplay(unittest.TestCase):
    def history_with_a_sent_signal(self):
        history = builder.History(SendSignalWorkflow, input={})
        executor = Executor(DOMAIN, SendSignalWorkflow)
        (decision,) = signal_decisions(executor.replay(Response(history=history, execution=None)).decisions)
        attributes = decision["signalExternalWorkflowExecutionDecisionAttributes"]
        history.add_decision_task_completed()
        history.add_signal_execution_initiated(
            attributes["workflowId"],
            attributes["signalName"],
            input=format.decode(attributes["input"]),
            run_id=attributes["runId"],
            decision_id=history.last_id,
        )
        return history, history.last_id

    def replay(self, history):
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        SendSignalWorkflow.future = None
        executor = Executor(DOMAIN, SendSignalWorkflow)
        decisions = executor.replay(Response(history=history, execution=None)).decisions
        return executor, decisions, SendSignalWorkflow.future

    def test_a_signal_in_flight_is_not_sent_again(self):
        history, _ = self.history_with_a_sent_signal()

        executor, decisions, future = self.replay(history)

        assert [w["state"] for w in executor._history.external_workflows_signaling.values()] == [
            "signal_execution_initiated"
        ]
        assert signal_decisions(decisions) == []
        assert not future.done

    def test_a_refused_signal_is_not_sent_again_and_fails_its_future(self):
        history, initiated_id = self.history_with_a_sent_signal()
        history.add_signal_execution_failed(
            initiated_id, "target-wf", "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION", run_id="target-run"
        )

        executor, decisions, future = self.replay(history)

        assert [w["state"] for w in executor._history.external_workflows_signaling.values()] == [
            "signal_execution_failed"
        ]
        assert signal_decisions(decisions) == []
        assert future.finished
        assert isinstance(future.exception, exceptions.TaskFailed)
        assert future.exception.name == "a_signal"
        assert future.exception.reason == "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"

    def test_a_delivered_signal_finishes_its_future(self):
        history, initiated_id = self.history_with_a_sent_signal()
        history.add_external_workflow_signaled(initiated_id, "target-wf", "target-run")

        _, decisions, future = self.replay(history)

        assert signal_decisions(decisions) == []
        assert future.finished
        assert future.exception is None

    def test_a_rate_limited_signal_is_sent_again(self):
        history, initiated_id = self.history_with_a_sent_signal()
        history.add_signal_execution_failed(
            initiated_id, "target-wf", "SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_RATE_EXCEEDED", run_id="target-run"
        )

        _, decisions, future = self.replay(history)

        (decision,) = signal_decisions(decisions)
        assert decision["signalExternalWorkflowExecutionDecisionAttributes"]["workflowId"] == "target-wf"
        assert not future.done

    def test_a_directed_signal_is_sent_despite_a_received_signal_of_the_same_name(self):
        history = builder.History(SendSignalWorkflow, input={})
        history.add_signal("a_signal", {"args": [], "kwargs": {}})

        _, decisions, future = self.replay(history)

        (decision,) = signal_decisions(decisions)
        assert decision["signalExternalWorkflowExecutionDecisionAttributes"]["workflowId"] == "target-wf"
        assert not future.done

    def test_a_delivered_directed_signal_is_not_sent_again_after_a_received_signal_of_the_same_name(self):
        history, initiated_id = self.history_with_a_sent_signal()
        history.add_external_workflow_signaled(initiated_id, "target-wf", "target-run")
        history.add_signal("a_signal", {"args": [], "kwargs": {}})

        _, decisions, future = self.replay(history)

        assert signal_decisions(decisions) == []
        assert future.finished
        assert future.exception is None

    def replay_signal_to_itself(self, target, own_run_id="own-run", received=True):
        history = builder.History(SignalItselfWorkflow, input={})
        if received:
            history.add_signal("a_signal", {"args": [], "kwargs": {}})
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        SignalItselfWorkflow.future = None
        SignalItselfWorkflow.target = target
        executor = Executor(DOMAIN, SignalItselfWorkflow)
        executor._run_context = {"workflow_id": "own-wf", "run_id": own_run_id}
        decisions = executor.replay(Response(history=history, execution=None)).decisions
        return signal_decisions(decisions), SignalItselfWorkflow.future

    def test_a_signal_to_itself_is_found_in_the_received_signals(self):
        for target in (None, {"workflow_id": "own-wf"}, {"workflow_id": "own-wf", "run_id": "own-run"}):
            with self.subTest(target=target):
                decisions, future = self.replay_signal_to_itself(target)

                assert decisions == []
                assert future.finished

    def test_a_signal_to_itself_not_yet_received_is_sent(self):
        (decision,) = self.replay_signal_to_itself(None, received=False)[0]

        attributes = decision["signalExternalWorkflowExecutionDecisionAttributes"]
        assert (attributes["workflowId"], attributes["runId"]) == ("own-wf", "own-run")

    def test_a_signal_to_another_run_of_its_workflow_id_is_a_directed_signal(self):
        decisions, future = self.replay_signal_to_itself({"workflow_id": "own-wf", "run_id": "previous-run"})

        (decision,) = decisions
        assert decision["signalExternalWorkflowExecutionDecisionAttributes"]["runId"] == "previous-run"
        assert not future.done

    def history_with_a_propagated_signal_in_flight(self):
        history = builder.History(PropagateSignalsWorkflow, input={})
        history.add_child_workflow(PropagateSignalsWorkflow, last_state="started", workflow_id="child-wf")
        child_run_id = history.events[-1].workflow_execution["runId"]
        history.add_signal("a_signal", {"args": [], "kwargs": {}, "__propagate": True})
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        (decision,) = self.replay_propagation(history)
        attributes = decision["signalExternalWorkflowExecutionDecisionAttributes"]
        assert (attributes["workflowId"], attributes["runId"]) == ("child-wf", child_run_id)

        history.add_decision_task_completed()
        history.add_signal_execution_initiated(
            "child-wf",
            "a_signal",
            input=format.decode(attributes["input"]),
            run_id=child_run_id,
            decision_id=history.last_id,
        )
        initiated_id = history.last_id
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        return history, initiated_id, child_run_id, decision

    @staticmethod
    def replay_propagation(history):
        executor = Executor(DOMAIN, PropagateSignalsWorkflow)
        return signal_decisions(executor.replay(Response(history=history, execution=None)).decisions)

    def test_a_propagated_signal_in_flight_is_not_sent_again(self):
        history, _, _, _ = self.history_with_a_propagated_signal_in_flight()

        assert self.replay_propagation(history) == []

    def test_a_refused_propagated_signal_is_sent_again_only_if_rate_limited(self):
        for cause, sent_again in (
            ("UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION", False),
            ("SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_RATE_EXCEEDED", True),
        ):
            with self.subTest(cause=cause):
                history, initiated_id, child_run_id, decision = self.history_with_a_propagated_signal_in_flight()
                history.add_decision_task_completed()
                history.add_signal_execution_failed(initiated_id, "child-wf", cause, run_id=child_run_id)
                history.add_decision_task_scheduled()
                history.add_decision_task_started()

                assert self.replay_propagation(history) == ([decision] if sent_again else [])


@activity.with_attributes(version=DEFAULT_VERSION, raises_on_failure=True)
def mandatory_step(x):
    return x


class MandatoryChildWorkflow(BaseTestWorkflow):
    name = "mandatory_child_workflow"

    def run(self):
        pass


class OptionalUsesWorkflow(BaseTestWorkflow):
    def run(self):
        group = Group(
            ActivityTask(mandatory_step, 1),
            ChildWorkflowTask(MandatoryChildWorkflow),
            raises_on_failure=False,
        )
        futures.wait(self.submit(group))


class MandatoryStepWorkflow(BaseTestWorkflow):
    def run(self):
        futures.wait(self.submit(mandatory_step, 2))


class MandatoryChildUseWorkflow(BaseTestWorkflow):
    def run(self):
        futures.wait(self.submit(MandatoryChildWorkflow))


def replay_after_a_failure(workflow):
    history = builder.History(workflow, input={})
    (decision,) = replay_decisions(workflow, history)
    history.add_decision_task_completed()
    if decision["decisionType"] == "ScheduleActivityTask":
        attributes = decision["scheduleActivityTaskDecisionAttributes"]
        history.add_activity_task(
            mandatory_step, decision_id=history.last_id, last_state="failed", activity_id=attributes["activityId"]
        )
    else:
        attributes = decision["startChildWorkflowExecutionDecisionAttributes"]
        history.add_child_workflow(MandatoryChildWorkflow, last_state="failed", workflow_id=attributes["workflowId"])
    history.add_decision_task_scheduled()
    history.add_decision_task_started()
    (closing,) = replay_decisions(workflow, history)
    return closing["decisionType"]


class TestFailureSemanticsStayOnTheTask(unittest.TestCase):
    def test_a_mandatory_activity_failure_fails_the_workflow(self):
        assert replay_after_a_failure(MandatoryStepWorkflow) == "FailWorkflowExecution"

    def test_an_optional_use_elsewhere_leaves_the_activity_mandatory(self):
        replay_decisions(OptionalUsesWorkflow, builder.History(OptionalUsesWorkflow, input={}))
        assert mandatory_step.raises_on_failure is True
        assert replay_after_a_failure(MandatoryStepWorkflow) == "FailWorkflowExecution"

    def test_a_mandatory_child_workflow_failure_fails_the_workflow(self):
        assert replay_after_a_failure(MandatoryChildUseWorkflow) == "FailWorkflowExecution"

    def test_an_optional_use_elsewhere_leaves_the_child_workflow_mandatory(self):
        replay_decisions(OptionalUsesWorkflow, builder.History(OptionalUsesWorkflow, input={}))
        assert MandatoryChildWorkflow.raises_on_failure is True
        assert replay_after_a_failure(MandatoryChildUseWorkflow) == "FailWorkflowExecution"


@activity.with_attributes(version=DEFAULT_VERSION, raises_on_failure=True, idempotent=True)
def shared_step(x):
    return x


@activity.with_attributes(version=DEFAULT_VERSION, raises_on_failure=False, idempotent=True)
def optional_shared_step(x):
    return x


class OptionalThenMandatoryWorkflow(BaseTestWorkflow):
    def run(self):
        futures.wait(self.submit(Group(ActivityTask(shared_step, 1), raises_on_failure=False)))
        futures.wait(self.submit(shared_step, 1))


class MandatoryThenOptionalWorkflow(BaseTestWorkflow):
    def run(self):
        futures.wait(self.submit(shared_step, 1))
        futures.wait(self.submit(Group(ActivityTask(shared_step, 1), raises_on_failure=False)))


class CountingFailuresWorkflow(BaseTestWorkflow):
    failures: ClassVar[list[str]] = []

    def on_task_failure(self, failure_context):
        type(self).failures.append(failure_context.a_task.id)


class TwoUsesOfOneActivityWorkflow(CountingFailuresWorkflow):
    def run(self):
        futures.wait(self.submit(optional_shared_step, 1))
        futures.wait(self.submit(optional_shared_step, 1))


class TwoOptionalGroupsWorkflow(CountingFailuresWorkflow):
    def run(self):
        futures.wait(self.submit(Group(ActivityTask(shared_step, 1), raises_on_failure=False)))
        futures.wait(self.submit(Group(ActivityTask(shared_step, 1), raises_on_failure=False)))


def replay_after_a_shared_failure(workflow, an_activity):
    history = builder.History(workflow, input={})
    (decision,) = replay_decisions(workflow, history)
    history.add_decision_task_completed()
    history.add_activity_task(
        an_activity,
        decision_id=history.last_id,
        last_state="failed",
        activity_id=decision["scheduleActivityTaskDecisionAttributes"]["activityId"],
    )
    history.add_decision_task_scheduled()
    history.add_decision_task_started()
    return [d["decisionType"] for d in replay_decisions(workflow, history)]


class TestFailureOfASharedTask(unittest.TestCase):
    def test_a_mandatory_use_after_an_optional_one_fails_the_workflow(self):
        assert replay_after_a_shared_failure(OptionalThenMandatoryWorkflow, shared_step) == ["FailWorkflowExecution"]

    def test_a_mandatory_use_before_an_optional_one_fails_the_workflow(self):
        assert replay_after_a_shared_failure(MandatoryThenOptionalWorkflow, shared_step) == ["FailWorkflowExecution"]

    def test_tasks_sharing_the_activity_handle_the_failure_once(self):
        CountingFailuresWorkflow.failures = []
        assert replay_after_a_shared_failure(TwoUsesOfOneActivityWorkflow, optional_shared_step) == [
            "CompleteWorkflowExecution"
        ]
        assert len(CountingFailuresWorkflow.failures) == 1

    def test_tasks_with_their_own_attributes_each_handle_the_failure(self):
        CountingFailuresWorkflow.failures = []
        assert replay_after_a_shared_failure(TwoOptionalGroupsWorkflow, shared_step) == ["CompleteWorkflowExecution"]
        assert len(CountingFailuresWorkflow.failures) == 2
        assert len(set(CountingFailuresWorkflow.failures)) == 1


class RecordMarkerWorkflow(BaseTestWorkflow):
    future = None

    def run(self):
        type(self).future = self.submit(self.record_marker("a_marker", "some details"))
        futures.wait(type(self).future)


class TestRefusedMarkerReplay(unittest.TestCase):
    def history_with_a_refused_marker(self):
        history = builder.History(RecordMarkerWorkflow, input={})
        (decision,) = self.replay(history)[0]
        assert decision["recordMarkerDecisionAttributes"]["markerName"] == "a_marker"
        history.add_decision_task_completed()
        history.add_marker_record_failed("a_marker", decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        return history

    @staticmethod
    def replay(history):
        RecordMarkerWorkflow.future = None
        decisions = replay_decisions(RecordMarkerWorkflow, history)
        return [d for d in decisions if d["decisionType"] == "RecordMarker"], RecordMarkerWorkflow.future

    def test_a_refused_marker_is_not_recorded_again_and_fails_its_future(self):
        history = self.history_with_a_refused_marker()

        decisions, future = self.replay(history)

        assert decisions == []
        assert future.finished
        assert isinstance(future.exception, exceptions.TaskFailed)
        assert future.exception.name == "a_marker"
        assert future.exception.reason == "OPERATION_NOT_PERMITTED"

    def test_a_recorded_marker_wins_over_a_refusal_whatever_their_order(self):
        for recorded_first in (True, False):
            with self.subTest(recorded_first=recorded_first):
                history = builder.History(RecordMarkerWorkflow, input={})
                history.add_decision_task_completed()
                if recorded_first:
                    history.add_marker("a_marker", "some details")
                history.add_marker_record_failed("a_marker", decision_id=history.last_id)
                if not recorded_first:
                    history.add_marker("a_marker", "some details")
                history.add_decision_task_scheduled()
                history.add_decision_task_started()

                decisions, future = self.replay(history)

                assert decisions == []
                assert future.finished
                assert future.exception is None

    def test_a_refusal_does_not_stand_for_another_marker_name(self):
        history = builder.History(RecordMarkerWorkflow, input={})
        history.add_decision_task_completed()
        history.add_marker_record_failed("another_marker", decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        (decision,) = self.replay(history)[0]

        assert decision["recordMarkerDecisionAttributes"]["markerName"] == "a_marker"


class OneActivityWorkflow(BaseTestWorkflow):
    future = None

    def run(self):
        type(self).future = self.submit(increment, 1)
        futures.wait(type(self).future)


class TestCanceledReplay(unittest.TestCase):
    ACTIVITY_ID = "activity-tests.data.activities.increment-1"

    def test_a_canceled_activity_cancels_its_future(self):
        for started in (True, False):
            with self.subTest(started=started):
                history = builder.History(OneActivityWorkflow, input={})
                history.add_decision_task_completed()
                history.add_activity_task(
                    increment,
                    decision_id=history.last_id,
                    last_state="started" if started else "scheduled",
                    activity_id=self.ACTIVITY_ID,
                )
                scheduled_id = history.last_id - 1 if started else history.last_id
                started_id = history.last_id if started else None
                history.add_activity_task_cancel_requested(self.ACTIVITY_ID)
                history.add_activity_task_canceled(
                    scheduled_id, started=started_id, cancel_requested=history.last_id, details="given up"
                )
                canceled_id = history.last_id
                history.add_decision_task_scheduled()
                history.add_decision_task_started()

                OneActivityWorkflow.future = None
                executor = Executor(DOMAIN, OneActivityWorkflow)
                decisions = executor.replay(Response(history=history, execution=None)).decisions

                assert OneActivityWorkflow.future.cancelled
                assert [d["decisionType"] for d in decisions] == ["CompleteWorkflowExecution"]
                details = executor._history.activities[self.ACTIVITY_ID]
                assert details["state"] == "canceled"
                assert details["canceled_id"] == canceled_id
                assert details["canceled_timestamp"] == history.events[-3].timestamp
                assert details["details"] == "given up"
                assert details["name"] == "tests.data.activities.increment"

    def test_a_canceled_workflow_execution_is_parsed(self):
        swf_history = builder.History(OneActivityWorkflow, input={})
        swf_history.add_decision_task_completed()
        swf_history.add_workflow_execution_canceled(decision_id=swf_history.last_id, details="given up")
        history = History(swf_history)

        history.parse()

        assert history.workflow["state"] == "canceled"
        assert history.workflow["canceled_id"] == swf_history.last_id
        assert history.workflow["canceled_timestamp"] == swf_history.events[-1].timestamp
        assert history.workflow["decision_task_completed_event_id"] == swf_history.last_id - 1
        assert history.workflow["details"] == "given up"


@activity.with_attributes(version=DEFAULT_VERSION, raises_on_failure=True, retry=2)
def mandatory_with_retries(x):
    return x


class TwoActivitiesWorkflow(BaseTestWorkflow):
    futures = None

    def run(self):
        type(self).futures = [self.submit(increment, 1), self.submit(increment, 2)]
        futures.wait(*type(self).futures)


class MandatoryActivityWorkflow(BaseTestWorkflow):
    activity = raise_on_failure

    def run(self):
        futures.wait(self.submit(type(self).activity))


class MandatoryWithRetriesWorkflow(MandatoryActivityWorkflow):
    activity = mandatory_with_retries


class IgnoreFailuresWorkflow(MandatoryActivityWorkflow):
    contexts: ClassVar[list] = []

    def on_task_failure(self, failure_context):
        type(self).contexts.append(
            (failure_context.exception.reason, failure_context.event["id"], failure_context.attempt_number)
        )
        return failure_context.decide_ignore()


def decision_types(decisions):
    return [d["decisionType"] for d in decisions]


def timer_attributes(decisions):
    (timer,) = [d for d in decisions if d["decisionType"] == "StartTimer"]
    return timer["startTimerDecisionAttributes"]


@mock.patch.object(Executor, "create_activity_type")
class TestRefusedScheduleReplay(unittest.TestCase):
    ACTIVITY_ID = "activity-tests.data.activities.increment-1"
    TRANSIENT_CAUSES = (
        "ACTIVITY_CREATION_RATE_EXCEEDED",
        "OPEN_ACTIVITIES_LIMIT_EXCEEDED",
        "ACTIVITY_ID_ALREADY_IN_USE",
    )

    @staticmethod
    def refuse(history, cause, activity_id=ACTIVITY_ID, activity=increment):
        history.add_decision_task_completed()
        history.add_activity_task_schedule_failed(
            activity_id, history.last_id, {"name": activity.name, "version": activity.version}, cause
        )
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

    @staticmethod
    def replay(history, workflow=OneActivityWorkflow):
        OneActivityWorkflow.future = None
        TwoActivitiesWorkflow.futures = None
        return replay_decisions(workflow, history)

    @staticmethod
    def wait_for(history, timer):
        history.add_decision_task_completed()
        history.add_timer_started(timer["timerId"], timer["startToFireTimeout"], decision_id=history.last_id)
        history.add_timer_fired(timer["timerId"], history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

    def test_a_first_missing_type_is_created_and_scheduled_again_at_once(self, create_activity_type):
        history = builder.History(OneActivityWorkflow, input={})
        self.refuse(history, "ACTIVITY_TYPE_DOES_NOT_EXIST")

        assert decision_types(self.replay(history)) == ["ScheduleActivityTask"]
        create_activity_type.assert_called_once_with(increment.name, increment.version)

    def test_a_transient_refusal_waits_for_a_timer(self, create_activity_type):
        for causes in [(c,) for c in self.TRANSIENT_CAUSES] + [("ACTIVITY_TYPE_DOES_NOT_EXIST",) * 2]:
            with self.subTest(causes=causes):
                history = builder.History(OneActivityWorkflow, input={})
                for cause in causes:
                    self.refuse(history, cause)

                decisions = self.replay(history)

                assert decision_types(decisions) == ["StartTimer"]
                assert timer_attributes(decisions)["startToFireTimeout"] == str(2 ** len(causes))

    def test_a_missing_type_is_created_again_on_every_refusal(self, create_activity_type):
        history = builder.History(OneActivityWorkflow, input={})
        self.refuse(history, "ACTIVITY_TYPE_DOES_NOT_EXIST")
        self.refuse(history, "ACTIVITY_TYPE_DOES_NOT_EXIST")

        self.replay(history)

        create_activity_type.assert_called_once_with(increment.name, increment.version)

    def test_the_activity_is_scheduled_once_its_timer_fired(self, create_activity_type):
        history = builder.History(OneActivityWorkflow, input={})
        self.refuse(history, "ACTIVITY_CREATION_RATE_EXCEEDED")
        timer = timer_attributes(self.replay(history))
        history.add_decision_task_completed()
        history.add_timer_started(timer["timerId"], timer["startToFireTimeout"], decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert self.replay(history) == []
        assert not OneActivityWorkflow.future.finished

        history.add_decision_task_completed()
        history.add_timer_fired(timer["timerId"], history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert decision_types(self.replay(history)) == ["ScheduleActivityTask"]

    def test_the_delay_doubles_up_to_a_cap_and_restarts_after_a_schedule(self, create_activity_type):
        history = builder.History(OneActivityWorkflow, input={})
        delays = []
        timer_ids = set()
        for _ in range(10):
            self.refuse(history, "OPEN_ACTIVITIES_LIMIT_EXCEEDED")
            timer = timer_attributes(self.replay(history))
            delays.append(int(timer["startToFireTimeout"]))
            timer_ids.add(timer["timerId"])
            self.wait_for(history, timer)
            assert decision_types(self.replay(history)) == ["ScheduleActivityTask"]

        assert delays == [2, 4, 8, 16, 32, 64, 128, 256, 300, 300]
        assert len(timer_ids) == 10

        history.add_decision_task_completed()
        history.add_activity_task_scheduled(increment, history.last_id, activity_id=self.ACTIVITY_ID)
        history.add_activity_task_timed_out("SCHEDULE_TO_START", scheduled=history.last_id)
        self.refuse(history, "OPEN_ACTIVITIES_LIMIT_EXCEEDED")

        assert timer_attributes(self.replay(history))["startToFireTimeout"] == "2"

    def test_a_permanent_refusal_fails_the_future_without_scheduling_again(self, create_activity_type):
        history = builder.History(OneActivityWorkflow, input={})
        self.refuse(history, "DEFAULT_TASK_LIST_UNDEFINED")

        assert decision_types(self.replay(history)) == ["CompleteWorkflowExecution"]
        exception = OneActivityWorkflow.future.exception
        assert isinstance(exception, exceptions.TaskFailed)
        assert (exception.name, exception.reason) == (self.ACTIVITY_ID, "DEFAULT_TASK_LIST_UNDEFINED")

    def test_a_permanent_refusal_of_a_mandatory_activity_fails_the_workflow(self, create_activity_type):
        history = builder.History(MandatoryActivityWorkflow, input={})
        self.refuse(
            history,
            "ACTIVITY_TYPE_DEPRECATED",
            activity_id=f"activity-{raise_on_failure.name}-1",
            activity=raise_on_failure,
        )

        assert decision_types(self.replay(history, MandatoryActivityWorkflow)) == ["FailWorkflowExecution"]

    def test_permanent_refusals_use_up_the_retries(self, create_activity_type):
        history = builder.History(MandatoryWithRetriesWorkflow, input={})
        outcomes = []
        for _ in range(mandatory_with_retries.retry + 1):
            self.refuse(
                history,
                "ACTIVITY_TYPE_DEPRECATED",
                activity_id=f"activity-{mandatory_with_retries.name}-1",
                activity=mandatory_with_retries,
            )
            outcomes.append(decision_types(self.replay(history, MandatoryWithRetriesWorkflow)))

        assert outcomes == [["ScheduleActivityTask"], ["ScheduleActivityTask"], ["FailWorkflowExecution"]]

    def test_a_permanent_refusal_reaches_on_task_failure(self, create_activity_type):
        IgnoreFailuresWorkflow.contexts = []
        activity_id = f"activity-{raise_on_failure.name}-1"
        history = builder.History(IgnoreFailuresWorkflow, input={})
        self.refuse(history, "OPERATION_NOT_PERMITTED", activity_id=activity_id, activity=raise_on_failure)

        assert decision_types(self.replay(history, IgnoreFailuresWorkflow)) == ["CompleteWorkflowExecution"]
        assert IgnoreFailuresWorkflow.contexts == [("OPERATION_NOT_PERMITTED", activity_id, 1)]

    def test_each_refused_activity_gets_its_own_outcome(self, create_activity_type):
        history = builder.History(TwoActivitiesWorkflow, input={})
        history.add_decision_task_completed()
        decision_id = history.last_id
        causes = {
            "activity-tests.data.activities.increment-1": "OPERATION_NOT_PERMITTED",
            "activity-tests.data.activities.increment-2": "ACTIVITY_TYPE_DEPRECATED",
        }
        for activity_id, cause in causes.items():
            history.add_activity_task_schedule_failed(
                activity_id, decision_id, {"name": increment.name, "version": increment.version}, cause
            )
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert decision_types(self.replay(history, TwoActivitiesWorkflow)) == ["CompleteWorkflowExecution"]
        assert [f.exception.reason for f in TwoActivitiesWorkflow.futures] == list(causes.values())


class ChildWorkflow(BaseTestWorkflow):
    name = "child_workflow"

    def run(self, x=0):
        return x


class ChildWithRetriesWorkflow(ChildWorkflow):
    name = "child_with_retries"
    retry = 2


class OptionalChildWorkflow(ChildWorkflow):
    name = "optional_child"
    raises_on_failure = False


class ParentWorkflow(BaseTestWorkflow):
    child = ChildWorkflow
    futures = None
    contexts: ClassVar[list] = []

    def run(self):
        type(self).futures = [self.submit(type(self).child)]
        futures.wait(*type(self).futures)


class ParentWithRetriesWorkflow(ParentWorkflow):
    child = ChildWithRetriesWorkflow


class TwoOptionalChildrenWorkflow(ParentWorkflow):
    def run(self):
        type(self).futures = [self.submit(OptionalChildWorkflow, 1), self.submit(OptionalChildWorkflow, 2)]
        futures.wait(*type(self).futures)


class IgnoreChildFailuresWorkflow(ParentWorkflow):
    def on_task_failure(self, failure_context):
        type(self).contexts.append(
            (failure_context.exception.reason, failure_context.event["id"], failure_context.attempt_number)
        )
        return failure_context.decide_ignore()


def child_ids(decisions):
    return [
        d["startChildWorkflowExecutionDecisionAttributes"]["workflowId"]
        for d in decisions
        if d["decisionType"] == "StartChildWorkflowExecution"
    ]


@mock.patch("simpleflow.swf.mapper.models.WorkflowType.save")
class TestRefusedChildStartReplay(unittest.TestCase):
    TRANSIENT_CAUSES = ("CHILD_CREATION_RATE_EXCEEDED", "OPEN_CHILDREN_LIMIT_EXCEEDED", "OPEN_WORKFLOWS_LIMIT_EXCEEDED")

    @staticmethod
    def replay(history, workflow):
        workflow.futures = None
        return replay_decisions(workflow, history)

    def refuse(self, history, workflow, cause, children=None):
        child = children or workflow.child
        (workflow_id,) = child_ids(self.replay(builder.History(workflow, input={}), workflow))
        history.add_decision_task_completed()
        history.add_child_workflow_start_failed(child, workflow_id, cause, decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        return workflow_id

    def test_a_first_missing_type_is_created_and_started_again_at_once(self, save):
        history = builder.History(ParentWorkflow, input={})
        self.refuse(history, ParentWorkflow, "WORKFLOW_TYPE_DOES_NOT_EXIST")

        assert decision_types(self.replay(history, ParentWorkflow)) == ["StartChildWorkflowExecution"]
        save.assert_called_once_with()

    def test_a_transient_refusal_waits_for_a_timer(self, save):
        for causes in [(c,) for c in self.TRANSIENT_CAUSES] + [("WORKFLOW_TYPE_DOES_NOT_EXIST",) * 2]:
            with self.subTest(causes=causes):
                history = builder.History(ParentWorkflow, input={})
                for cause in causes:
                    self.refuse(history, ParentWorkflow, cause)

                decisions = self.replay(history, ParentWorkflow)

                assert decision_types(decisions) == ["StartTimer"]
                assert timer_attributes(decisions)["startToFireTimeout"] == str(2 ** len(causes))

    def test_the_child_is_started_once_its_timer_fired(self, save):
        history = builder.History(ParentWorkflow, input={})
        self.refuse(history, ParentWorkflow, "CHILD_CREATION_RATE_EXCEEDED")
        timer = timer_attributes(self.replay(history, ParentWorkflow))
        history.add_decision_task_completed()
        history.add_timer_started(timer["timerId"], timer["startToFireTimeout"], decision_id=history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert self.replay(history, ParentWorkflow) == []

        history.add_decision_task_completed()
        history.add_timer_fired(timer["timerId"], history.last_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert decision_types(self.replay(history, ParentWorkflow)) == ["StartChildWorkflowExecution"]

    def test_the_delay_restarts_after_the_child_started(self, save):
        history = builder.History(ParentWithRetriesWorkflow, input={})
        workflow_id = self.refuse(history, ParentWithRetriesWorkflow, "CHILD_CREATION_RATE_EXCEEDED")
        self.refuse(history, ParentWithRetriesWorkflow, "CHILD_CREATION_RATE_EXCEEDED")
        assert timer_attributes(self.replay(history, ParentWithRetriesWorkflow))["startToFireTimeout"] == "4"

        history.add_decision_task_completed()
        history.add_child_workflow(ChildWithRetriesWorkflow, last_state="failed", workflow_id=workflow_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        assert decision_types(self.replay(history, ParentWithRetriesWorkflow)) == ["StartChildWorkflowExecution"]
        self.refuse(history, ParentWithRetriesWorkflow, "CHILD_CREATION_RATE_EXCEEDED")

        assert timer_attributes(self.replay(history, ParentWithRetriesWorkflow))["startToFireTimeout"] == "2"

    def test_permanent_refusals_use_up_the_retries(self, save):
        history = builder.History(ParentWithRetriesWorkflow, input={})
        outcomes = []
        for _ in range(ChildWithRetriesWorkflow.retry + 1):
            self.refuse(history, ParentWithRetriesWorkflow, "WORKFLOW_TYPE_DEPRECATED")
            outcomes.append(decision_types(self.replay(history, ParentWithRetriesWorkflow)))

        assert outcomes == [
            ["StartChildWorkflowExecution"],
            ["StartChildWorkflowExecution"],
            ["FailWorkflowExecution"],
        ]

    def test_a_permanent_refusal_reaches_on_task_failure(self, save):
        IgnoreChildFailuresWorkflow.contexts = []
        history = builder.History(IgnoreChildFailuresWorkflow, input={})
        workflow_id = self.refuse(history, IgnoreChildFailuresWorkflow, "OPERATION_NOT_PERMITTED")

        assert decision_types(self.replay(history, IgnoreChildFailuresWorkflow)) == ["CompleteWorkflowExecution"]
        assert IgnoreChildFailuresWorkflow.contexts == [("OPERATION_NOT_PERMITTED", workflow_id, 1)]

    def test_each_refused_child_gets_its_own_outcome(self, save):
        history = builder.History(TwoOptionalChildrenWorkflow, input={})
        workflow_ids = child_ids(
            self.replay(builder.History(TwoOptionalChildrenWorkflow, input={}), TwoOptionalChildrenWorkflow)
        )
        causes = ["OPERATION_NOT_PERMITTED", "WORKFLOW_TYPE_DEPRECATED"]
        history.add_decision_task_completed()
        decision_id = history.last_id
        for workflow_id, cause in zip(workflow_ids, causes):
            history.add_child_workflow_start_failed(OptionalChildWorkflow, workflow_id, cause, decision_id=decision_id)
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        decisions = self.replay(history, TwoOptionalChildrenWorkflow)

        assert decision_types(decisions) == ["CompleteWorkflowExecution"]
        assert [f.exception.reason for f in TwoOptionalChildrenWorkflow.futures] == causes


def refuse_timer(history, timer, cause):
    history.add_decision_task_completed()
    history.add_timer_start_failed(timer["timerId"], cause, decision_id=history.last_id)
    history.add_decision_task_scheduled()
    history.add_decision_task_started()


def wake_up(history):
    history.add_decision_task_completed()
    history.add_signal("wake_up")
    history.add_decision_task_scheduled()
    history.add_decision_task_started()


@mock.patch.object(Executor, "create_activity_type")
class TestRefusedBackoffTimerReplay(unittest.TestCase):
    @staticmethod
    def refused_activity(workflow=OneActivityWorkflow, activity_=increment):
        history = builder.History(workflow, input={})
        TestRefusedScheduleReplay.refuse(
            history, "OPEN_ACTIVITIES_LIMIT_EXCEEDED", activity_id=f"activity-{activity_.name}-1", activity=activity_
        )
        return history

    @staticmethod
    def refused_child():
        history = builder.History(ParentWorkflow, input={})
        (workflow_id,) = child_ids(replay_decisions(ParentWorkflow, builder.History(ParentWorkflow, input={})))
        history.add_decision_task_completed()
        history.add_child_workflow_start_failed(
            ChildWorkflow, workflow_id, "OPEN_CHILDREN_LIMIT_EXCEEDED", decision_id=history.last_id
        )
        history.add_decision_task_scheduled()
        history.add_decision_task_started()
        return history

    def cases(self):
        return (
            ("activity", OneActivityWorkflow, self.refused_activity),
            ("child workflow", ParentWorkflow, self.refused_child),
        )

    def test_too_many_open_timers_waits_for_another_event(self, create_activity_type):
        for kind, workflow, refused in self.cases():
            with self.subTest(kind):
                history = refused()
                timer = timer_attributes(replay_decisions(workflow, history))
                refuse_timer(history, timer, "OPEN_TIMERS_LIMIT_EXCEEDED")

                assert replay_decisions(workflow, history) == []

                wake_up(history)

                assert timer_attributes(replay_decisions(workflow, history)) == timer

    def test_waiting_survives_a_decision_timeout(self, create_activity_type):
        history = self.refused_activity()
        timer = timer_attributes(replay_decisions(OneActivityWorkflow, history))
        refuse_timer(history, timer, "OPEN_TIMERS_LIMIT_EXCEEDED")
        history.add_decision_task_timed_out()
        history.add_decision_task_scheduled()
        history.add_decision_task_started()

        assert replay_decisions(OneActivityWorkflow, history) == []
        assert not OneActivityWorkflow.future.finished

    def test_a_throttled_timer_starts_again_at_once(self, create_activity_type):
        for kind, workflow, refused in self.cases():
            with self.subTest(kind):
                history = refused()
                timer = timer_attributes(replay_decisions(workflow, history))
                refuse_timer(history, timer, "TIMER_CREATION_RATE_EXCEEDED")

                assert timer_attributes(replay_decisions(workflow, history)) == timer

    def test_an_otherwise_refused_timer_fails_the_attempt(self, create_activity_type):
        history = self.refused_activity()
        timer = timer_attributes(replay_decisions(OneActivityWorkflow, history))
        refuse_timer(history, timer, "OPERATION_NOT_PERMITTED")

        assert decision_types(replay_decisions(OneActivityWorkflow, history)) == ["CompleteWorkflowExecution"]
        exception = OneActivityWorkflow.future.exception
        assert exception.reason == "OPEN_ACTIVITIES_LIMIT_EXCEEDED"
        assert "OPERATION_NOT_PERMITTED" in str(exception.details)

        history = self.refused_activity(MandatoryActivityWorkflow, raise_on_failure)
        timer = timer_attributes(replay_decisions(MandatoryActivityWorkflow, history))
        refuse_timer(history, timer, "OPERATION_NOT_PERMITTED")

        assert decision_types(replay_decisions(MandatoryActivityWorkflow, history)) == ["FailWorkflowExecution"]

    def test_otherwise_refused_timers_use_up_the_retries(self, create_activity_type):
        history = builder.History(MandatoryWithRetriesWorkflow, input={})
        outcomes = []
        for _ in range(mandatory_with_retries.retry + 1):
            TestRefusedScheduleReplay.refuse(
                history,
                "OPEN_ACTIVITIES_LIMIT_EXCEEDED",
                activity_id=f"activity-{mandatory_with_retries.name}-1",
                activity=mandatory_with_retries,
            )
            timer = timer_attributes(replay_decisions(MandatoryWithRetriesWorkflow, history))
            refuse_timer(history, timer, "OPERATION_NOT_PERMITTED")
            outcomes.append(decision_types(replay_decisions(MandatoryWithRetriesWorkflow, history)))

        assert outcomes == [["ScheduleActivityTask"], ["ScheduleActivityTask"], ["FailWorkflowExecution"]]


@activity.with_attributes(raises_on_failure=True)
def print_me_n_times(s, n, raises=False):
    if raises:
        raise ValueError(f"Number: {s * n}")
    return s * n


class ExampleJumboWorkflow(BaseTestWorkflow):
    """
    Example workflow definition used in tests below.
    """

    def run(self, s, n, raises=False):
        a = self.submit(print_me_n_times, s, n, raises=raises)
        futures.wait(a)
        return a.result


class TestSimpleflowSwfExecutorWithJumboFields(MockSWFTestCase):
    @mock.patch.dict("os.environ", {"SIMPLEFLOW_JUMBO_FIELDS_BUCKET": "jumbo-bucket"})
    def test_jumbo_fields_are_replaced_correctly(self):
        # prepare
        self.register_activity_type("tests.test_simpleflow.swf.test_executor.print_me_n_times", "default")

        # start execution
        self.start_workflow_execution(input='{"args": ["012345679", 10000]}')

        # decider part
        result = self.build_decisions(ExampleJumboWorkflow)
        assert len(result.decisions) == 1
        self.take_decisions(result.decisions, result.execution_context)

        # worker part
        self.process_activity_task()

        # now check the history
        events = self.get_workflow_execution_history()["events"]

        activity_result_evt = events[-2]
        assert activity_result_evt["eventType"] == "ActivityTaskCompleted"
        result = activity_result_evt["activityTaskCompletedEventAttributes"]["result"]

        assert re.search(r"^simpleflow\+s3://jumbo-bucket/[a-z0-9-]+ 90002$", result)

    @mock.patch.dict("os.environ", {"SIMPLEFLOW_JUMBO_FIELDS_BUCKET": "jumbo-bucket"})
    def test_jumbo_fields_in_task_failed_is_decoded(self):
        # prepare execution
        self.register_activity_type("tests.test_simpleflow.swf.test_executor.print_me_n_times", "default")

        # start execution
        self.start_workflow_execution(
            input='{"args": ["012345679", 10000], "kwargs": {"raises": true}}',
        )

        # decider part
        result = self.build_decisions(ExampleJumboWorkflow)
        assert len(result.decisions) == 1
        self.take_decisions(result.decisions, result.execution_context)

        # worker part
        self.process_activity_task()

        # now check the history
        events = self.get_workflow_execution_history()["events"]

        activity_result_evt = events[-2]
        assert activity_result_evt["eventType"] == "ActivityTaskFailed"
        attrs = activity_result_evt["activityTaskFailedEventAttributes"]
        assert re.search(r"simpleflow\+s3://jumbo-bucket/[a-z0-9-]+ \d{4,}", attrs["reason"])
        assert re.search(r"simpleflow\+s3://jumbo-bucket/[a-z0-9-]+ \d{4,}", attrs["details"])
        details = format.decode(attrs["details"])
        assert details["error"] == "ValueError"
        assert len(details["message"]) > 9 * 10_000

        # decide again (should lead to workflow failure)
        result = self.build_decisions(ExampleJumboWorkflow)
        assert len(result.decisions) == 1
        assert result.decisions[0]["decisionType"] == "FailWorkflowExecution"
        self.take_decisions(result.decisions, result.execution_context)

        # now check history again
        events = self.get_workflow_execution_history()["events"]

        event = events[-1]
        assert event["eventType"] == "WorkflowExecutionFailed"
        attrs = event["workflowExecutionFailedEventAttributes"]

        details = format.decode(attrs["details"], use_proxy=False)
        assert isinstance(details, dict)
        assert re.search(r"^Number: 012345.*", details["message"])

        reason = format.decode(attrs["reason"], use_proxy=False)
        assert re.search(
            r"^Workflow execution error in activity-tests.test_simpleflow.swf."
            r'test_executor.print_me_n_times: "ValueError: Number: 012345679\d+"$',
            reason,
        )
