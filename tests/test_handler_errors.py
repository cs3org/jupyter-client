"""Extension handlers answer CS3 failures with a matching HTTP status, not 500."""

import json

import pytest
from cs3client.exceptions import (
    AlreadyExistsException,
    AuthenticationException,
    FileLockedException,
    NotFoundException,
    PermissionDeniedException,
)
from tornado.httpclient import HTTPClientError

from cs3_jupyter.cs3vfs.statuscodehandler import ErrorToHttpCode, StatusCodeHandler

pytest_plugins = ["pytest_jupyter.jupyter_server"]


def translated(cs3_error):
    """The error a handler sees: what handle_errors raised for cs3_error."""
    try:
        StatusCodeHandler().handle_errors(cs3_error)
    except OSError as e:
        return e
    pytest.fail("handle_errors did not raise")


@pytest.mark.parametrize(
    ("cs3_error", "status"),
    [
        (NotFoundException("x"), 404),
        (PermissionDeniedException("x"), 403),
        (FileLockedException("x"), 423),
        (AlreadyExistsException("x"), 409),
        (RuntimeError("x"), 500),
    ],
)
def test_translated_errors_keep_their_status(cs3_error, status):
    assert ErrorToHttpCode().map_exception_to_http_code(translated(cs3_error)) == status


def test_untranslated_auth_failure_is_401():
    """e.g. the token decode behind user_idp, which reaches no handle_errors."""
    assert ErrorToHttpCode().map_exception_to_http_code(AuthenticationException("x")) == 401


@pytest.fixture
def jp_server_config(patch_cs3):
    return {
        "ServerApp": {"jpserver_extensions": {"cs3_jupyter.server_extension": True}},
        "CS3Mixin": {"root_path": "/eos"},
    }


async def test_link_on_missing_file_is_404(jp_fetch, jp_serverapp):
    def create_public_share(path, role, **kwargs):
        StatusCodeHandler().handle_errors(NotFoundException("no such file"))

    jp_serverapp.web_app.settings["cs3_sharing_client"].create_public_share = create_public_share

    with pytest.raises(HTTPClientError) as exc:
        await jp_fetch(
            "cs3", "shares", "link", method="POST", body=json.dumps({"role": "VIEWER"}), params={"path": "f.txt"},
        )
    assert exc.value.code == 404
