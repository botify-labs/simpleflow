from __future__ import annotations

import botocore.exceptions
import pytest

import simpleflow.swf.mapper.settings
from simpleflow.swf.mapper import exceptions
from simpleflow.swf.mapper.actors import worker
from simpleflow.swf.mapper.models.domain import Domain

simpleflow.swf.mapper.settings.set(aws_access_key_id="fakeaccesskey", aws_secret_access_key="fakesecret")


def client_error(code: str, status: int) -> botocore.exceptions.ClientError:
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": "test"}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "RecordActivityTaskHeartbeat",
    )


@pytest.mark.parametrize(
    "error, expected",
    [
        (client_error("UnknownResourceFault", 400), exceptions.DoesNotExistError),
        (client_error("ThrottlingException", 400), exceptions.RateLimitExceededError),
        (client_error("ValidationException", 400), exceptions.ResponseError),
        (client_error("ServiceUnavailable", 503), exceptions.TransientError),
        (client_error("InternalFailure", 500), exceptions.TransientError),
        (botocore.exceptions.EndpointConnectionError(endpoint_url="https://swf"), exceptions.TransientError),
        (botocore.exceptions.ReadTimeoutError(endpoint_url="https://swf"), exceptions.TransientError),
        (botocore.exceptions.ConnectionClosedError(endpoint_url="https://swf"), exceptions.TransientError),
    ],
)
def test_heartbeat_error_mapping(monkeypatch, error, expected):
    actor = worker.ActivityWorker(Domain("TestDomain"), "test-task-list")

    def record_activity_task_heartbeat(*args, **kwargs):
        raise error

    monkeypatch.setattr(actor, "record_activity_task_heartbeat", record_activity_task_heartbeat)

    with pytest.raises(expected) as raised:
        actor.heartbeat("token")
    assert type(raised.value) is expected
