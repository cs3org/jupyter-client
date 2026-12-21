"""Existence checks answer "not there" only for failures about the path."""

import pytest
from cs3client.exceptions import (
    AuthenticationException,
    FileLockedException,
    PermissionDeniedException,
    UnavailableException,
    UnknownException,
)

from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager
from cs3_jupyter.cs3vfs.statuscodehandler import StorageAuthError, StorageUnavailableError

from conftest import DIR, make_manager

ROOT = "/fakeroot"

EXISTENCE_CHECKS = [("vfs_exists", ROOT), ("is_dir", ROOT), ("is_file", f"{ROOT}/f")]


@pytest.fixture
def manager(patch_cs3):
    patch_cs3.files[ROOT] = DIR
    patch_cs3.files[f"{ROOT}/f"] = b"abc"
    return make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)


def fail_stat(monkeypatch, fake_cs3, errors):
    """Make the next stat calls raise `errors`, one each, then work."""
    plain = fake_cs3.stat
    calls = []

    def stat(token, resource):
        calls.append(resource)
        if errors:
            raise errors.pop(0)
        return plain(token, resource)

    monkeypatch.setattr(fake_cs3, "stat", stat)
    return calls


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
def test_existence_check_retries_an_expired_token(manager, patch_cs3, monkeypatch, method, path):
    calls = fail_stat(monkeypatch, patch_cs3, [AuthenticationException("expired")])

    # an expired token is not "this path does not exist"
    assert getattr(manager, method)(path) is True
    assert (len(calls), manager.auth.refreshes) == (2, 1)


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
def test_existence_check_raises_when_the_retry_fails_too(manager, patch_cs3, monkeypatch, method, path):
    fail_stat(monkeypatch, patch_cs3, [AuthenticationException("expired"), AuthenticationException("expired")])

    with pytest.raises(StorageAuthError):
        getattr(manager, method)(path)


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
def test_existence_check_raises_when_reva_cannot_be_reached(manager, patch_cs3, monkeypatch, method, path):
    calls = fail_stat(monkeypatch, patch_cs3, [UnavailableException("failed to connect to all addresses")])

    with pytest.raises(StorageUnavailableError):
        getattr(manager, method)(path)
    assert (len(calls), manager.auth.refreshes) == (1, 0)


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
def test_existence_check_raises_when_the_login_cannot_reach_reva(manager, monkeypatch, method, path):
    def get_token():
        raise UnavailableException("Failed to authenticate: failed to connect to all addresses")

    monkeypatch.setattr(manager.auth, "get_token", get_token)

    with pytest.raises(StorageUnavailableError):
        getattr(manager, method)(path)


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
@pytest.mark.parametrize(
    "error",
    [
        # reva answered, with a status it has no better code for (EOS's ENOTDIR)
        UnknownException("Not a directory"),
        # os.path.exists answers False for EACCES too
        PermissionDeniedException("denied"),
    ],
)
def test_existence_check_treats_path_errors_as_missing(manager, patch_cs3, monkeypatch, method, path, error):
    calls = fail_stat(monkeypatch, patch_cs3, [error])

    assert getattr(manager, method)(path) is False
    assert (len(calls), manager.auth.refreshes) == (1, 0)


@pytest.mark.parametrize(("method", "path"), EXISTENCE_CHECKS)
@pytest.mark.parametrize(
    ("error", "message"),
    [(FileLockedException("locked"), "Resource is locked"), (RuntimeError("a bug"), "a bug")],
)
def test_existence_check_raises_other_errors(manager, patch_cs3, monkeypatch, method, path, error, message):
    # a failure nobody expected must not pass for a missing file
    fail_stat(monkeypatch, patch_cs3, [error])

    with pytest.raises(OSError, match=message):
        getattr(manager, method)(path)


def test_dir_size_retries_an_expired_token(manager, patch_cs3, monkeypatch):
    calls = fail_stat(monkeypatch, patch_cs3, [AuthenticationException("expired")])

    assert manager.get_dir_size(f"{ROOT}/f") == 3
    assert (len(calls), manager.auth.refreshes) == (2, 1)
