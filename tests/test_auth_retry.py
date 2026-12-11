"""Only authentication failures are worth a token re-read and a retry."""

import errno
import logging

import pytest
from cs3client.exceptions import AuthenticationException, PermissionDeniedException

from cs3_jupyter.cs3vfs.statuscodehandler import CS3AuthError, StatusCodeHandler
from cs3_jupyter.cs3vfs.utils import retry_on_auth_failure


class Caller:
    """Makes one failing CS3 call through the retry decorator."""

    log = logging.getLogger("test")

    def __init__(self, error):
        self.error = error
        self.calls = 0
        self.refreshes = 0

    def _refresh_auth(self):
        self.refreshes += 1

    @retry_on_auth_failure
    def rpc(self):
        self.calls += 1
        StatusCodeHandler().handle_errors(self.error)


def test_auth_failure_refreshes_token_and_retries_once():
    caller = Caller(AuthenticationException("expired"))
    with pytest.raises(CS3AuthError):
        caller.rpc()
    assert (caller.calls, caller.refreshes) == (2, 1)


def test_permission_denied_is_not_retried():
    caller = Caller(PermissionDeniedException("view only"))
    with pytest.raises(PermissionError) as exc:
        caller.rpc()
    assert not isinstance(exc.value, CS3AuthError)
    assert (caller.calls, caller.refreshes) == (1, 0)


def test_permission_denied_carries_eacces():
    """perm_to_403 only turns EPERM/EACCES into a 403; anything else is a 500."""
    with pytest.raises(PermissionError) as exc:
        StatusCodeHandler().handle_errors(PermissionDeniedException("view only"))
    assert exc.value.errno == errno.EACCES
