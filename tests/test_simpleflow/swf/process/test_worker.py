from __future__ import annotations

import os
import unittest
from collections import namedtuple
from unittest.mock import patch

import pytest
from moto import mock_swf

from simpleflow.swf.mapper import exceptions
from simpleflow.swf.mapper.models.activity import ActivityTask
from simpleflow.swf.mapper.models.domain import Domain
from simpleflow.swf.process.worker import base
from simpleflow.swf.process.worker.base import ActivityPoller, ActivityWorker

FakeActivityType = namedtuple("FakeActivityType", ["name"])


@mock_swf
class TestActivityWorker(unittest.TestCase):
    def test_dispatch_is_catched_correctly(self):
        domain = Domain("test-domain")
        poller = ActivityPoller(domain, "task-list")

        # this activity does not exist, so it will provoke an
        # ImportError when dispatching
        activity_type = FakeActivityType("activity.does.not.exist")
        task = ActivityTask(domain, "task-list", activity_type=activity_type)

        worker = ActivityWorker()

        with patch.object(poller, "fail_with_retry") as mock:
            worker.process(poller, "token", task)

        self.assertEqual(1, mock.call_count)
        self.assertEqual(mock.call_args[0], ("token", task))
        self.assertIn("unable to import ", mock.call_args[1]["reason"])


class FakeProcess:
    """Stands for the activity's process: alive until the heartbeat loop reaps it."""

    pid = os.getpid()
    exitcode = None

    def __init__(self, *args, **kwargs):
        pass

    def start(self):
        pass

    def join(self, timeout=None):
        pass


@pytest.fixture
def spawn_with_heartbeats(monkeypatch):
    """Run spawn() with a fake activity process, answering each heartbeat from a list."""

    def run(heartbeat_outcomes):
        reaped = []
        monkeypatch.setattr(base.multiprocess, "Process", FakeProcess)
        monkeypatch.setattr(base, "reap_process_tree", reaped.append)
        with mock_swf():
            domain = Domain("test-domain")
            poller = ActivityPoller(domain, "task-list")
            task = ActivityTask(domain, "task-list", activity_type=FakeActivityType("activity.test"))
            outcomes = iter(heartbeat_outcomes)

            def heartbeat(token):
                outcome = next(outcomes)
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

            monkeypatch.setattr(poller, "heartbeat", heartbeat)
            base.spawn(poller, "token", task, heartbeat=0)
        return reaped

    return run


def test_spawn_keeps_heartbeating_after_a_transient_error(spawn_with_heartbeats, caplog):
    reaped = spawn_with_heartbeats([exceptions.TransientError("SWF answered 503"), {"cancelRequested": True}])

    assert reaped == [os.getpid()]
    assert "transient error when heartbeating for task activity.test" in caplog.text


def test_spawn_raises_on_other_heartbeat_errors(spawn_with_heartbeats):
    with pytest.raises(exceptions.ResponseError):
        spawn_with_heartbeats([exceptions.ResponseError("validation failed")])


if __name__ == "__main__":
    unittest.main()
