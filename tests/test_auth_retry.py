"""The auth retry sees cs3client's exceptions before they become builtin errors."""

import errno

import pytest
from cs3client.exceptions import AuthenticationException, PermissionDeniedException

from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager
from cs3_jupyter.cs3vfs.statuscodehandler import StorageAuthError

from conftest import DIR, make_manager

ROOT = "/fakeroot"


@pytest.fixture
def manager(patch_cs3):
    patch_cs3.files[ROOT] = DIR
    return make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)


def fail_make_dir(monkeypatch, fake_cs3, errors):
    """Make the next make_dir calls raise `errors`, one each, then work."""
    plain = fake_cs3.make_dir
    calls = []

    def make_dir(token, resource):
        calls.append(resource)
        if errors:
            raise errors.pop(0)
        plain(token, resource)

    monkeypatch.setattr(fake_cs3, "make_dir", make_dir)
    return calls


def test_expired_token_is_refreshed_and_the_call_repeated(manager, patch_cs3, monkeypatch):
    calls = fail_make_dir(monkeypatch, patch_cs3, [AuthenticationException("expired")])

    manager.mkdir(f"{ROOT}/d")

    assert (len(calls), manager.auth.refreshes) == (2, 1)
    assert patch_cs3.files[f"{ROOT}/d"] is DIR


def test_auth_failure_after_the_retry_is_a_permission_error(manager, patch_cs3, monkeypatch):
    errors = [AuthenticationException("expired"), AuthenticationException("expired")]
    calls = fail_make_dir(monkeypatch, patch_cs3, errors)

    with pytest.raises(StorageAuthError):  # a PermissionError
        manager.mkdir(f"{ROOT}/d")
    assert (len(calls), manager.auth.refreshes) == (2, 1)


def test_permission_denied_is_not_retried(manager, patch_cs3, monkeypatch):
    calls = fail_make_dir(monkeypatch, patch_cs3, [PermissionDeniedException("denied")])

    with pytest.raises(PermissionError) as excinfo:
        manager.mkdir(f"{ROOT}/d")
    assert (len(calls), manager.auth.refreshes) == (1, 0)
    # EACCES lets perm_to_403 turn it into a 403.
    assert excinfo.value.errno == errno.EACCES
