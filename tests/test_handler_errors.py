"""Handlers answer CS3 failures with the matching HTTP status, not a 500."""

import json

import pytest
from cs3client.exceptions import AuthenticationException, PermissionDeniedException
from tornado.httpclient import HTTPClientError

pytest_plugins = ["pytest_jupyter.jupyter_server"]


@pytest.fixture
def jp_server_config(patch_cs3):
    return {
        "ServerApp": {"jpserver_extensions": {"cs3_jupyter.server_extension": True}},
        "CS3Mixin": {"root_path": "/eos"},
    }


def fail_stat(monkeypatch, fake_cs3, error):
    def stat(token, resource):
        raise error

    monkeypatch.setattr(fake_cs3, "stat", stat)


async def create_link_status(jp_fetch):
    with pytest.raises(HTTPClientError) as exc:
        await jp_fetch(
            "cs3", "shares", "link", method="POST", body=json.dumps({"role": "VIEWER"}), params={"path": "f.txt"},
        )
    return exc.value.code


async def test_link_on_missing_file_is_404(jp_fetch):
    # The fake storage has no f.txt, so its stat raises NotFoundException.
    assert await create_link_status(jp_fetch) == 404


async def test_link_without_permission_is_403(jp_fetch, patch_cs3, monkeypatch):
    fail_stat(monkeypatch, patch_cs3, PermissionDeniedException("denied"))

    assert await create_link_status(jp_fetch) == 403


async def test_link_with_a_failing_token_is_401_after_one_retry(jp_fetch, jp_serverapp, patch_cs3, monkeypatch):
    fail_stat(monkeypatch, patch_cs3, AuthenticationException("expired"))

    assert await create_link_status(jp_fetch) == 401
    assert jp_serverapp.web_app.settings["cs3_sharing_client"].auth.refreshes == 1
