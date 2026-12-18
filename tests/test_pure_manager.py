"""Pure CS3 manager: lock-aware save funnel, chunked upload, read-only models."""

import asyncio
import time

import pytest
from cs3client.exceptions import AlreadyExistsException
from tornado.web import HTTPError

from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager

from conftest import DIR, make_manager

ROOT = "/fakeroot"


@pytest.fixture
def manager(patch_cs3):
    patch_cs3.put(ROOT)  # root exists...
    patch_cs3.files[ROOT] = DIR  # ...as a directory
    return make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)


@pytest.fixture
def strict_manager(manager, patch_cs3):
    """A manager whose backend refuses to clobber, the way reva/EOS does.

    The shared fake lets make_dir and rename_file overwrite silently, which
    hides guards that never fire. These tests need the storage to object.
    """
    plain_make_dir = patch_cs3.make_dir
    plain_rename = patch_cs3.rename_file

    def make_dir(token, resource):
        if resource._abs_path in patch_cs3.files:
            raise AlreadyExistsException("exists")
        plain_make_dir(token, resource)

    def rename_file(token, resource, newresource, lock_id=None):
        if newresource._abs_path in patch_cs3.files:
            raise AlreadyExistsException("exists")
        plain_rename(token, resource, newresource, lock_id=lock_id)

    patch_cs3.make_dir = make_dir
    patch_cs3.rename_file = rename_file
    return manager


def test_save_new_file_creates_and_locks(manager, patch_cs3):
    result = asyncio.run(
        manager.save({"type": "file", "content": "hello", "format": "text"}, "f.txt"),
    )
    assert patch_cs3.files[f"{ROOT}/f.txt"] == b"hello"
    assert patch_cs3.locks[f"{ROOT}/f.txt"]["app_name"] == manager.lock_holder
    assert result["writable"] is True


def test_save_new_empty_file_uses_touch(manager, patch_cs3):
    asyncio.run(manager.save({"type": "file", "content": "", "format": "text"}, "e.txt"))
    assert patch_cs3.files[f"{ROOT}/e.txt"] == b""
    assert patch_cs3.locks[f"{ROOT}/e.txt"]["app_name"] == manager.lock_holder


def test_save_foreign_locked_rejected(manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/f.txt", b"theirs", lock={"app_name": "collabora", "lock_id": "x"})
    with pytest.raises(HTTPError) as exc:
        asyncio.run(
            manager.save({"type": "file", "content": "mine", "format": "text"}, "f.txt"),
        )
    assert exc.value.status_code == 423
    assert patch_cs3.files[f"{ROOT}/f.txt"] == b"theirs"


def test_model_read_only_when_foreign_locked(manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/f.txt", b"x", lock={"app_name": "collabora", "lock_id": "x"})
    model = asyncio.run(manager.get("f.txt", content=True))
    assert model["writable"] is False


def test_model_read_only_without_write_permission(manager, patch_cs3):
    """A folder shared with "Can view" is reported read-only, not just its files."""
    patch_cs3.put(f"{ROOT}/share", DIR)
    patch_cs3.put(f"{ROOT}/share/f.txt", b"x")
    plain_stat = patch_cs3.stat

    def stat(token, resource):
        info = plain_stat(token, resource)
        if info.path.startswith(f"{ROOT}/share"):
            info.permission_set.create_container = False
            info.permission_set.delete = False
        return info

    patch_cs3.stat = stat
    assert not asyncio.run(manager.get("share", content=False))["writable"]
    assert not asyncio.run(manager.get("share/f.txt", content=False))["writable"]
    assert asyncio.run(manager.get("", content=False))["writable"]


def test_delete_foreign_locked_rejected(manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/f.txt", b"x", lock={"app_name": "collabora", "lock_id": "x"})
    with pytest.raises(HTTPError) as exc:
        asyncio.run(manager.delete_file("f.txt"))
    assert exc.value.status_code == 423


def test_rename_foreign_locked_rejected(manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/f.txt", b"x", lock={"app_name": "collabora", "lock_id": "x"})
    with pytest.raises(HTTPError) as exc:
        asyncio.run(manager.rename_file("f.txt", "g.txt"))
    assert exc.value.status_code == 423


def test_mkdir_over_existing_directory_is_a_noop(strict_manager, patch_cs3):
    """Regression: _save_directory fed self.exists() an OS path.

    exists() takes an API path and re-prefixes it with root_dir, so the guard
    never matched and every mkdir was pushed to the storage. reva answers
    ALREADY_EXISTS, which surfaced as a 500 instead of a quiet no-op.
    """
    patch_cs3.files[f"{ROOT}/existing"] = DIR
    asyncio.run(strict_manager.save({"type": "directory"}, "existing"))
    assert patch_cs3.files[f"{ROOT}/existing"] is DIR


def test_mkdir_over_existing_file_is_400(strict_manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/f.txt", b"x")
    with pytest.raises(HTTPError) as exc:
        asyncio.run(strict_manager.save({"type": "directory"}, "f.txt"))
    assert exc.value.status_code == 400
    assert "Not a directory" in exc.value.log_message


def test_rename_onto_existing_is_409_not_500(strict_manager, patch_cs3):
    """The clash must be caught here, not bubble up as a storage error."""
    patch_cs3.put(f"{ROOT}/a.txt", b"a")
    patch_cs3.put(f"{ROOT}/b.txt", b"b")
    with pytest.raises(HTTPError) as exc:
        asyncio.run(strict_manager.rename_file("a.txt", "b.txt"))
    assert exc.value.status_code == 409
    assert patch_cs3.files[f"{ROOT}/a.txt"] == b"a"  # source untouched


def test_rename_to_free_name_succeeds(strict_manager, patch_cs3):
    patch_cs3.put(f"{ROOT}/a.txt", b"a")
    asyncio.run(strict_manager.rename_file("a.txt", "fresh.txt"))
    assert patch_cs3.files[f"{ROOT}/fresh.txt"] == b"a"
    assert f"{ROOT}/a.txt" not in patch_cs3.files


def test_model_build_stats_once(manager, patch_cs3):
    """exists(), is_dir(), lstat() and access() are all the same Stat."""
    patch_cs3.put(f"{ROOT}/f.txt", b"hello")
    patch_cs3.calls.clear()
    asyncio.run(manager.get("f.txt", content=False))
    assert patch_cs3.calls["stat"] == 1


def test_copy_streams_server_side_without_locking(manager, patch_cs3):
    """A copy destination is a new file, not an open document: no lock on it."""
    patch_cs3.put(f"{ROOT}/a.txt", b"x")

    model = asyncio.run(manager.copy("a.txt"))

    assert patch_cs3.files[f"{ROOT}/a-Copy1.txt"] == b"x"
    assert model["path"].lstrip("/") == "a-Copy1.txt"
    assert patch_cs3.locks == {}


@pytest.mark.parametrize(("path", "copied", "content"), [("a.txt", "a-Copy1.txt", b"x"), ("d", "d-Copy1/b.txt", b"y")])
def test_copy_does_not_block_the_server(manager, patch_cs3, monkeypatch, path, copied, content):
    """A copy moves whole files through the server: other requests must not wait for it."""
    patch_cs3.put(f"{ROOT}/a.txt", b"x")
    patch_cs3.files[f"{ROOT}/d"] = DIR
    patch_cs3.put(f"{ROOT}/d/b.txt", b"y")
    ticks, ticks_during_reads = [], []
    read_file = patch_cs3.read_file

    def slow_read_file(*args, **kwargs):
        before = len(ticks)
        time.sleep(0.2)
        ticks_during_reads.append(len(ticks) - before)
        return read_file(*args, **kwargs)

    monkeypatch.setattr(patch_cs3, "read_file", slow_read_file)

    async def tick():
        while True:
            ticks.append(1)
            await asyncio.sleep(0.01)

    async def copy_while_ticking():
        ticker = asyncio.ensure_future(tick())
        await manager.copy(path, "")  # into the top folder, as JupyterLab asks
        ticker.cancel()

    asyncio.run(copy_while_ticking())

    assert patch_cs3.files[f"{ROOT}/{copied}"] == content
    # the event loop kept running during every download
    assert ticks_during_reads
    assert all(n > 0 for n in ticks_during_reads)


def test_read_joins_a_file_that_arrives_in_chunks(manager, patch_cs3, monkeypatch):
    patch_cs3.put(f"{ROOT}/f.bin", b"abcdef")
    monkeypatch.setattr(patch_cs3, "read_file", lambda *args, **kwargs: iter([b"ab", b"cd", b"ef"]))

    assert manager.read_file(f"{ROOT}/f.bin", format="byte") == (b"abcdef", "byte")


def test_chunked_upload_assembles_file(manager, patch_cs3):
    """Regression: without a chunk-aware save every chunk truncate-overwrote."""
    asyncio.run(manager.save({"type": "file", "content": "aa", "format": "text", "chunk": 1}, "big.txt"))
    asyncio.run(manager.save({"type": "file", "content": "bb", "format": "text", "chunk": 2}, "big.txt"))
    asyncio.run(manager.save({"type": "file", "content": "cc", "format": "text", "chunk": -1}, "big.txt"))
    assert patch_cs3.files[f"{ROOT}/big.txt"] == b"aabbcc"
    # the upload holds our lock from chunk 1 onwards
    assert patch_cs3.locks[f"{ROOT}/big.txt"]["app_name"] == manager.lock_holder


def test_is_hidden_ignores_the_local_disk(patch_cs3, tmp_path):
    # Something we cannot read is mounted where the storage would be, like
    # EOS FUSE without a Kerberos ticket. Only the name decides.
    manager = make_manager(CS3LargeFileManager, patch_cs3, root_dir=str(tmp_path))
    (tmp_path / "user").mkdir(mode=0)
    assert not asyncio.run(manager.is_hidden("user/r/rwelande"))
    assert asyncio.run(manager.is_hidden("user/.hidden"))
