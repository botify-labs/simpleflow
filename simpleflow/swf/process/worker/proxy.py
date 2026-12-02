"""
Poll proxy: share one SWF long poll between the workers of an instance.

Each worker process normally holds its own PollForActivityTask connection to SWF. With many
workers per instance and many instances, SWF's limit on open polls is reached and workers
stop getting tasks. The proxy holds a single poll per instance: workers POST their poll to
the proxy, which forwards it to SWF and returns SWF's answer.

The server is single-threaded on purpose: requests are served one after the other, so there
is never more than one poll in flight to SWF. Waiting workers queue in the listen backlog.

A worker queued behind other polls may give up (HTTP timeout) before its own poll is served.
The proxy therefore checks that the worker is still connected before polling SWF, and again
before answering: a task polled for a worker that went away is kept and handed to the next
poll on the same domain and task list, instead of being lost until it times out.
"""

from __future__ import annotations

import json
import select
import signal
import socket
import urllib.error
import urllib.request
from collections import defaultdict, deque
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError, ReadTimeoutError

from simpleflow import logger
from simpleflow.boto3_utils import SWF_READ_TIMEOUT
from simpleflow.swf.mapper.core import ConnectedSWFObject
from simpleflow.utils import remove_none

__all__ = ["DEFAULT_HOST", "DEFAULT_PORT", "PollProxy", "poll_for_activity_task", "start"]

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 4242
POLL_PATH = "/poll-for-activity-task"
# The proxy's SWF client gives up after SWF_READ_TIMEOUT; leave it time to answer.
CLIENT_TIMEOUT = SWF_READ_TIMEOUT + 5
OPERATION_NAME = "PollForActivityTask"
# A connection that does not send its request in time would block the single-threaded server.
REQUEST_TIMEOUT = 5
MAX_REQUEST_SIZE = 64 * 1024


class PollProxyHandler(BaseHTTPRequestHandler):
    server: PollProxy
    # HTTP/1.0: one request per connection. Keep-alive would let one worker hold the
    # single-threaded server.
    protocol_version = "HTTP/1.0"
    timeout = REQUEST_TIMEOUT

    def do_POST(self) -> None:
        if self.path != POLL_PATH:
            self._send_json(HTTPStatus.NOT_FOUND, _error("NotFound", f"unknown path {self.path}"))
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= MAX_REQUEST_SIZE:
                raise ValueError(f"invalid Content-Length {length}")
            request = json.loads(self.rfile.read(length))
            domain = request["domain"]
            task_list = request["taskList"]["name"]
            identity = request.get("identity")
            if not isinstance(domain, str) or not isinstance(task_list, str):
                raise TypeError("domain and taskList.name must be strings")
        except (ValueError, KeyError, TypeError) as e:
            self._send_json(HTTPStatus.BAD_REQUEST, _error("BadRequest", str(e)))
            return

        if not self._client_connected():
            logger.debug("poll proxy: worker left before its poll on %s/%s", domain, task_list)
            return

        key = (domain, task_list)
        task = self.server.pop_pending(key)
        if task is None:
            try:
                task = self.server.swf.poll_for_activity_task(domain, task_list, identity=identity)
            except ReadTimeoutError:
                task = {}
            except ClientError as e:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"Error": e.response.get("Error", {})})
                return
            except BotoCoreError as e:
                self._send_json(HTTPStatus.BAD_GATEWAY, _error(type(e).__name__, str(e)))
                return
            task.pop("ResponseMetadata", None)

        has_task = bool(task.get("taskToken"))
        if has_task and not self._client_connected():
            self.server.push_pending(key, task)
            return
        try:
            self._send_json(HTTPStatus.OK, task)
        except OSError:
            if has_task:
                self.server.push_pending(key, task)
            raise

    def _client_connected(self) -> bool:
        """
        Whether the worker still waits for an answer. Its request is fully read, so a
        readable socket means the worker closed its end (or sent garbage).
        """
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return True
            return self.connection.recv(1, socket.MSG_PEEK) != b""
        except OSError:
            return False

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        logger.debug("poll proxy: %s - %s", self.address_string(), format % args)


class PollProxy(HTTPServer):
    """
    Single-threaded HTTP server forwarding activity task polls to SWF.
    """

    allow_reuse_address = True
    # Every worker of the instance may wait to be served.
    request_queue_size = 1024

    def __init__(
        self,
        server_address: tuple[str, int] = (DEFAULT_HOST, DEFAULT_PORT),
        swf: ConnectedSWFObject | None = None,
    ) -> None:
        super().__init__(server_address, PollProxyHandler)
        self.swf = swf or ConnectedSWFObject()
        self.pending: defaultdict[tuple[str, str], deque[dict[str, Any]]] = defaultdict(deque)
        self.is_alive = False

    def push_pending(self, key: tuple[str, str], task: dict[str, Any]) -> None:
        logger.info(
            "poll proxy: worker left, keeping activity id=%s for the next poll on %s/%s",
            task.get("activityId"),
            *key,
        )
        self.pending[key].append(task)

    def pop_pending(self, key: tuple[str, str]) -> dict[str, Any] | None:
        tasks = self.pending.get(key)
        if not tasks:
            return None
        task = tasks.popleft()
        if not tasks:
            del self.pending[key]
        return task

    def run(self, poll_interval: float = 1.0) -> None:
        """
        Serve until stop() is called. A poll in progress finishes first.
        """
        self.timeout = poll_interval
        self.is_alive = True
        while self.is_alive:
            self.handle_request()
        nb_pending = sum(len(tasks) for tasks in self.pending.values())
        if nb_pending:
            logger.warning("poll proxy: stopping with %d undelivered activity tasks", nb_pending)

    def stop(self) -> None:
        self.is_alive = False


def start(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
    """
    Run a poll proxy until SIGTERM or SIGINT.
    """
    with PollProxy((host, port)) as server:

        def _stop(signum, frame):
            logger.info("poll proxy: caught signal %s, stopping", signal.Signals(signum).name)
            server.stop()

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)
        logger.info("poll proxy: listening on http://%s:%d", host, server.server_address[1])
        server.run()


def poll_for_activity_task(
    proxy_url: str,
    domain: str,
    task_list: str,
    identity: str | None = None,
    timeout: float = CLIENT_TIMEOUT,
) -> dict[str, Any]:
    """
    Poll for an activity task through a poll proxy.

    Mirrors ConnectedSWFObject.poll_for_activity_task: returns SWF's response (without a
    taskToken when no task came), raises botocore's ClientError on error.
    """
    body = json.dumps(remove_none({"domain": domain, "taskList": {"name": task_list}, "identity": identity}))
    request = urllib.request.Request(
        check_proxy_url(proxy_url).rstrip("/") + POLL_PATH,
        data=body.encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # nosec B310
            return json.load(response)
    except urllib.error.HTTPError as e:
        try:
            error = json.load(e)["Error"]
        except (ValueError, KeyError, TypeError):
            error = {"Code": f"HTTP{e.code}", "Message": e.reason}
        raise ClientError({"Error": error}, OPERATION_NAME) from e
    except urllib.error.URLError as e:
        if isinstance(e.reason, TimeoutError):
            return {}
        raise ClientError(_error("PollProxyUnreachable", f"{proxy_url}: {e.reason}"), OPERATION_NAME) from e
    except TimeoutError:
        # Queued behind other workers' polls: same as an empty poll.
        return {}
    except OSError as e:
        raise ClientError(_error("PollProxyUnreachable", f"{proxy_url}: {e}"), OPERATION_NAME) from e


def check_proxy_url(proxy_url: str) -> str:
    if not proxy_url.startswith(("http://", "https://")):
        raise ValueError(f"invalid poll proxy URL {proxy_url!r}: expected http://host:port")
    return proxy_url


def _error(code: str, message: str) -> dict[str, Any]:
    return {"Error": {"Code": code, "Message": message}}
