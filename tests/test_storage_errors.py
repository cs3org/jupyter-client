"""An unreachable reva, or one that rejects the login, answers with a message the UI can show."""

import json
from types import SimpleNamespace

import pytest
from cs3client.exceptions import AuthenticationException, UnavailableException
from tornado.httpclient import HTTPClientError

from cs3_jupyter import cs3mixin
from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager
from cs3_jupyter.cs3vfs.statuscodehandler import (
    STORAGE_AUTH_FAILED,
    STORAGE_UNAVAILABLE,
    StorageAuthError,
    StorageUnavailableError,
)

from conftest import make_manager

pytest_plugins = ["pytest_jupyter.jupyter_server"]


@pytest.fixture
def jp_server_config(patch_cs3):
    return {
        "ServerApp": {
            "jpserver_extensions": {"cs3_jupyter.server_extension": True},
            "contents_manager_class": "cs3_jupyter.cs3largefilemanager.CS3LargeFileManager",
        },
        "CS3Mixin": {"root_path": "/eos"},
    }


@pytest.fixture
def unreachable(patch_cs3, monkeypatch):
    """Make every stat fail as if reva could not be reached. Returns the attempts."""
    attempts = []

    def stat(token, resource):
        attempts.append(resource)
        raise UnavailableException("failed to connect to all addresses")

    monkeypatch.setattr(patch_cs3, "stat", stat)
    return attempts


@pytest.fixture
def down_at_startup(patch_cs3, monkeypatch):
    """Make creating the cs3client fail, as when reva is down, until `reva["up"]` is set."""
    reva = {"up": False, "tries": 0}

    def connect(config, name, log):
        reva["tries"] += 1
        if not reva["up"]:
            raise UnavailableException("Failed to connect to Reva via GRPC")
        return SimpleNamespace(file=patch_cs3)

    monkeypatch.setattr(cs3mixin, "CS3Client", connect)
    return reva


@pytest.fixture
def retry_at_once(monkeypatch):
    """Let every request try to reach reva again, instead of waiting CONNECT_RETRY_SECONDS."""
    monkeypatch.setattr(cs3mixin, "CONNECT_RETRY_SECONDS", 0)


@pytest.fixture
def rejected(patch_cs3, monkeypatch):
    """Make every stat fail as if reva rejected the token. Returns the attempts."""
    attempts = []

    def stat(token, resource):
        attempts.append(resource)
        raise AuthenticationException("authentication failed for type: bearer")

    monkeypatch.setattr(patch_cs3, "stat", stat)
    return attempts


async def failed_response(fetch):
    with pytest.raises(HTTPClientError) as exc:
        await fetch
    return exc.value.code, json.loads(exc.value.response.body)


async def test_contents_api_answers_503_with_a_message(jp_fetch, unreachable):
    code, body = await failed_response(jp_fetch("api", "contents", "f.txt"))

    assert (code, body["message"]) == (503, STORAGE_UNAVAILABLE)
    # The first failure ends the request, instead of every later call trying again.
    assert len(unreachable) == 1


async def test_handlers_answer_503_with_a_message(jp_fetch, unreachable):
    code, body = await failed_response(
        jp_fetch("cs3", "shares", "link", method="POST", body=json.dumps({"role": "VIEWER"}), params={"path": "f.txt"}),
    )

    assert (code, body["error"]) == (503, STORAGE_UNAVAILABLE)


async def test_contents_api_answers_401_with_a_message_when_the_login_fails(jp_fetch, rejected):
    code, body = await failed_response(jp_fetch("api", "contents", "f.txt"))

    assert (code, body["message"]) == (401, STORAGE_AUTH_FAILED)
    # One attempt and its retry with the token read again, then the request ends.
    assert len(rejected) == 2


async def test_handlers_answer_401_with_a_message_when_the_login_fails(jp_fetch, rejected):
    code, body = await failed_response(
        jp_fetch("cs3", "shares", "link", method="POST", body=json.dumps({"role": "VIEWER"}), params={"path": "f.txt"}),
    )

    assert (code, body["error"]) == (401, STORAGE_AUTH_FAILED)


def test_rejected_login_is_still_a_permission_error():
    # Code that caught the old PermissionError("Authentication failed") still does.
    assert isinstance(StorageAuthError(), PermissionError)


async def test_server_starts_while_reva_is_down_and_connects_once_it_is_up(down_at_startup, retry_at_once, jp_fetch):
    code, body = await failed_response(jp_fetch("api", "contents", "missing.txt"))
    assert (code, body["message"]) == (503, STORAGE_UNAVAILABLE)

    down_at_startup["up"] = True
    # reva answers now: the file is simply not there
    with pytest.raises(HTTPClientError) as exc:
        await jp_fetch("api", "contents", "missing.txt")
    assert exc.value.code == 404


def test_reva_down_since_startup_is_not_tried_on_every_request(down_at_startup, patch_cs3):
    manager = make_manager(CS3LargeFileManager, patch_cs3, root_path="/eos")
    assert down_at_startup["tries"] == 1

    for _ in range(3):
        with pytest.raises(StorageUnavailableError):
            manager.vfs_exists("/eos")
    # each try blocks the server, so the requests right after fail at once
    assert down_at_startup["tries"] == 1


def test_unavailable_storage_is_still_an_oserror():
    # so `except OSError`, as in the lock refresher, keeps catching it
    assert isinstance(StorageUnavailableError(), OSError)

