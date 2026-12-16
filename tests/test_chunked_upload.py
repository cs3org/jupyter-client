"""Chunked uploads reach reva in one write, not a re-upload per chunk."""

import asyncio
import base64
import inspect

import pytest
from cs3client.exceptions import AuthenticationException
from tornado.web import HTTPError

from cs3_jupyter import chunkedupload
from cs3_jupyter.cs3largefilemanager import CS3HybridLargeFileManager, CS3LargeFileManager

from conftest import DIR, make_manager

ROOT = "/fakeroot"


@pytest.fixture(params=["cs3", "hybrid"])
def new_manager(request, patch_cs3, tmp_path):
    """Make a manager; calling it again stands for the server after a restart."""
    if request.param == "cs3":
        patch_cs3.files[ROOT] = DIR
        return lambda: make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)
    # The hybrid's FUSE mount is a temporary directory.
    return lambda: make_manager(CS3HybridLargeFileManager, patch_cs3, root_dir=str(tmp_path))


@pytest.fixture
def manager(new_manager):
    return new_manager()


def send(manager, chunk, data):
    model = {"type": "file", "format": "base64", "content": base64.b64encode(data).decode(), "chunk": chunk}
    saved = manager.save(model, "big.bin")  # the hybrid's save is sync
    return asyncio.run(saved) if inspect.isawaitable(saved) else saved


def upload(manager, chunks):
    for i, data in enumerate(chunks, start=1):
        send(manager, -1 if i == len(chunks) else i, data)


def os_path(manager):
    return manager._get_os_path("big.bin")


def stored(manager, fake_cs3):
    return fake_cs3.files[os_path(manager)]


def test_upload_writes_the_whole_file_once(manager, patch_cs3):
    chunks = [bytes([i]) * 1024 for i in range(20)]

    upload(manager, chunks)

    assert stored(manager, patch_cs3) == b"".join(chunks)
    # Appending through CS3 read the file back and wrote it all, per chunk.
    assert (patch_cs3.calls["write_file"], patch_cs3.calls["read_file"]) == (1, 0)


def test_an_existing_file_is_untouched_until_the_last_chunk(manager, patch_cs3):
    patch_cs3.put(os_path(manager), b"old content")

    send(manager, 1, b"new-1")
    send(manager, 2, b"new-2")
    # An upload abandoned here leaves the file as it was.
    assert stored(manager, patch_cs3) == b"old content"

    send(manager, -1, b"new-3")
    assert stored(manager, patch_cs3) == b"new-1new-2new-3"
    assert patch_cs3.calls["write_file"] == 1  # so EOS keeps one version


def test_a_new_first_chunk_starts_the_upload_over(manager, patch_cs3):
    send(manager, 1, b"old-1")
    send(manager, 2, b"old-2")

    upload(manager, [b"new-1", b"new-2"])

    assert stored(manager, patch_cs3) == b"new-1new-2"


def test_a_chunk_from_a_lost_upload_is_refused(manager, new_manager, patch_cs3):
    send(manager, 1, b"first")
    restarted = new_manager()

    with pytest.raises(HTTPError) as exc:
        send(restarted, -1, b"last")
    assert exc.value.status_code == 409
    assert stored(manager, patch_cs3) == b""  # created empty by the first chunk
    manager._drop_upload(os_path(manager))  # the old server's copy


def test_an_idle_upload_is_dropped(manager, monkeypatch):
    now = 1000.0
    monkeypatch.setattr(chunkedupload.time, "monotonic", lambda: now)
    send(manager, 1, b"first")

    now += chunkedupload.UPLOAD_IDLE_SECONDS + 1
    with pytest.raises(HTTPError) as exc:
        send(manager, 2, b"second")
    assert exc.value.status_code == 409
    assert manager._uploads == {}


def test_an_upload_over_the_memory_limit_goes_through_a_file(manager, patch_cs3, monkeypatch):
    monkeypatch.setattr(chunkedupload, "UPLOAD_MEMORY_LIMIT", 8)

    upload(manager, [b"a" * 10, b"b" * 10, b"c" * 10])

    assert stored(manager, patch_cs3) == b"a" * 10 + b"b" * 10 + b"c" * 10


def test_a_retried_final_write_sends_the_file_from_its_start(manager, patch_cs3, monkeypatch):
    plain = patch_cs3.write_file
    writes = []

    def write_file(token, resource, content, size, app_name=None, lock_id=None):
        writes.append(size)
        if len(writes) == 1:  # the final write: use up the file, then fail on the token
            b"".join(content)
            raise AuthenticationException("expired")
        plain(token, resource, content, size, app_name, lock_id)

    monkeypatch.setattr(patch_cs3, "write_file", write_file)
    monkeypatch.setattr(manager, "_refresh_auth", lambda: None)

    upload(manager, [b"a" * 10, b"b" * 10, b"c" * 10])

    assert writes == [30, 30]
    assert stored(manager, patch_cs3) == b"a" * 10 + b"b" * 10 + b"c" * 10
