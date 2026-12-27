from __future__ import annotations

import json
import select
import socket
import threading
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

from simpleflow.swf.mapper.exceptions import DoesNotExistError, PollTimeout, ResponseError
from simpleflow.swf.mapper.models.domain import Domain
from simpleflow.swf.process.worker import proxy
from simpleflow.swf.process.worker.base import ActivityPoller

TASK = {
    "taskToken": "token",
    "activityId": "activity-1",
    "startedEventId": 5,
    "workflowExecution": {"workflowId": "wf", "runId": "run"},
    "activityType": {"name": "tests.data.activities.increment", "version": "1.0"},
    "input": '{"args": [1]}',
}


@pytest.fixture
def swf():
    return Mock()


@pytest.fixture
def server(swf):
    with proxy.PollProxy(("127.0.0.1", 0), swf=swf) as server:
        yield server


def url(server: proxy.PollProxy) -> str:
    return f"http://127.0.0.1:{server.server_address[1]}"


def serve(server: proxy.PollProxy, nb_requests: int = 1) -> threading.Thread:
    def run():
        for _ in range(nb_requests):
            server.handle_request()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def poll(server: proxy.PollProxy, **kwargs):
    thread = serve(server)
    try:
        return proxy.poll_for_activity_task(url(server), "domain", "task-list", **kwargs)
    finally:
        thread.join(5)


def send_and_leave(server: proxy.PollProxy) -> None:
    """A worker sending its poll then going away (as on a client timeout)."""
    body = json.dumps({"domain": "domain", "taskList": {"name": "task-list"}}).encode()
    with socket.create_connection(server.server_address) as sock:
        sock.sendall(
            b"POST /poll-for-activity-task HTTP/1.0\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body),
        )


def test_forwards_the_poll(server, swf):
    swf.poll_for_activity_task.return_value = {**TASK, "ResponseMetadata": {"HTTPStatusCode": 200}}

    assert poll(server, identity="worker-1") == TASK
    swf.poll_for_activity_task.assert_called_once_with("domain", "task-list", identity="worker-1")


def test_empty_poll(server, swf):
    swf.poll_for_activity_task.return_value = {"startedEventId": 0}

    assert poll(server) == {"startedEventId": 0}


def test_swf_read_timeout_is_an_empty_poll(server, swf):
    swf.poll_for_activity_task.side_effect = ReadTimeoutError(endpoint_url="https://swf")

    assert poll(server) == {}


def test_swf_error_is_raised_in_the_worker(server, swf):
    swf.poll_for_activity_task.side_effect = ClientError(
        {"Error": {"Code": "UnknownResourceFault", "Message": "Unknown domain"}},
        "PollForActivityTask",
    )

    with pytest.raises(ClientError) as exc_info:
        poll(server)

    assert exc_info.value.response["Error"] == {"Code": "UnknownResourceFault", "Message": "Unknown domain"}


def test_swf_connection_error_is_raised_in_the_worker(server, swf):
    swf.poll_for_activity_task.side_effect = EndpointConnectionError(endpoint_url="https://swf")

    with pytest.raises(ClientError) as exc_info:
        poll(server)

    assert exc_info.value.response["Error"]["Code"] == "EndpointConnectionError"


def test_bad_request(server, swf):
    thread = serve(server)
    with socket.create_connection(server.server_address) as sock:
        sock.sendall(b"POST /poll-for-activity-task HTTP/1.0\r\nContent-Length: 2\r\n\r\n{}")
        answer = sock.makefile("rb").read()
    thread.join(5)

    assert answer.startswith(b"HTTP/1.0 400")
    swf.poll_for_activity_task.assert_not_called()


@pytest.mark.parametrize("request_start", [b"", b"POST /poll-for-activity-task HTTP/1.0\r\nContent-Length: -1\r\n\r\n"])
def test_a_stalled_connection_does_not_block_the_proxy(server, swf, monkeypatch, request_start):
    monkeypatch.setattr(proxy.PollProxyHandler, "timeout", 0.1)
    swf.poll_for_activity_task.return_value = TASK
    with socket.create_connection(server.server_address) as stalled:
        stalled.sendall(request_start)
        thread = serve(server)  # serves the stalled connection
        thread.join(5)
        assert not thread.is_alive()

        assert poll(server) == TASK


def test_does_not_poll_for_a_worker_that_left(server, swf):
    send_and_leave(server)
    server.handle_request()

    swf.poll_for_activity_task.assert_not_called()


def test_keeps_the_task_of_a_worker_that_left_during_the_poll(server, swf):
    swf.poll_for_activity_task.return_value = TASK
    body = json.dumps({"domain": "domain", "taskList": {"name": "task-list"}}).encode()
    sock = socket.create_connection(server.server_address)
    sock.sendall(b"POST /poll-for-activity-task HTTP/1.0\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body))

    server.verify_request = Mock(return_value=True)

    def leave_then_get_task(*args, **kwargs):
        sock.close()
        # On macOS, the other end sees it a few microseconds later.
        connection = server.verify_request.call_args.args[0]
        assert select.select([connection], [], [], 5)[0]
        return TASK

    swf.poll_for_activity_task.side_effect = leave_then_get_task
    server.handle_request()
    assert server.pending

    swf.poll_for_activity_task.side_effect = AssertionError("should not poll SWF")
    assert poll(server) == TASK
    assert not server.pending


def test_pending_tasks_are_per_task_list(server, swf):
    server.push_pending(("domain", "other-task-list"), TASK)
    swf.poll_for_activity_task.return_value = {}

    assert poll(server) == {}
    assert server.pending


def test_client_timeout_is_an_empty_poll(server):
    # Nobody serves: the request waits in the listen backlog.
    assert proxy.poll_for_activity_task(url(server), "domain", "task-list", timeout=0.1) == {}


def test_unreachable_proxy():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    with pytest.raises(ClientError) as exc_info:
        proxy.poll_for_activity_task(f"http://127.0.0.1:{port}", "domain", "task-list")

    assert exc_info.value.response["Error"]["Code"] == "PollProxyUnreachable"


def test_run_stops(server):
    server.stop()
    thread = threading.Thread(target=server.run, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    server.stop()
    thread.join(5)

    assert not thread.is_alive()


class TestActivityPoller:
    def test_polls_through_the_proxy(self, server, swf):
        swf.poll_for_activity_task.return_value = TASK
        poller = ActivityPoller(Domain("domain"), "task-list", proxy=url(server))

        thread = serve(server)
        response = poller.poll(identity="worker-1")
        thread.join(5)

        assert response.task_token == "token"
        assert response.activity_task.activity_id == "activity-1"
        swf.poll_for_activity_task.assert_called_once_with("domain", "task-list", identity="worker-1")

    def test_empty_poll(self, server, swf):
        swf.poll_for_activity_task.return_value = {"startedEventId": 0}
        poller = ActivityPoller(Domain("domain"), "task-list", proxy=url(server))

        thread = serve(server)
        with pytest.raises(PollTimeout):
            poller.poll()
        thread.join(5)

    @pytest.mark.parametrize(
        ("code", "exception"),
        [("UnknownResourceFault", DoesNotExistError), ("PollProxyUnreachable", ResponseError)],
    )
    def test_errors(self, server, swf, code, exception):
        swf.poll_for_activity_task.side_effect = ClientError({"Error": {"Code": code, "Message": ""}}, "Poll")
        poller = ActivityPoller(Domain("domain"), "task-list", proxy=url(server))

        thread = serve(server)
        with pytest.raises(exception):
            poller.poll()
        thread.join(5)

    def test_invalid_proxy_url(self):
        with pytest.raises(ValueError, match="invalid poll proxy URL"):
            ActivityPoller(Domain("domain"), "task-list", proxy="127.0.0.1:4242")
