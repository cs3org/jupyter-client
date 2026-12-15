"""Checkpoints work through the contents manager's CS3 client and stat cache."""

import asyncio
import datetime
import re
from types import SimpleNamespace

import pytest
from jupyter_server.services.contents.handlers import _checkpoint_id_regex

from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager

from conftest import DIR, make_manager

ROOT = "/fakeroot"
V1_KEY = "1700000000.c123cc9d"  # an EOS version key
V1_ID = "MTcwMDAwMDAwMC5jMTIzY2M5ZA"  # V1_KEY in URL-safe base64
V1_TIME = datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)  # mtime 1700000000


@pytest.fixture
def manager(patch_cs3):
    patch_cs3.files[ROOT] = DIR
    manager = make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)
    version = SimpleNamespace(key=V1_KEY, mtime=1700000000)
    restored = []
    manager.client.checkpoint = SimpleNamespace(
        list_file_versions=lambda token, resource: [version],
        restore_file_version=lambda token, resource, key: restored.append(key),
        restored=restored,
    )
    return manager


def test_list_checkpoints_sees_a_file_the_manager_just_saved(manager):
    checkpoints = manager.checkpoints
    # Missing file: the placeholder checkpoint, and "not found" is now cached.
    assert asyncio.run(checkpoints.list_checkpoints("new.txt"))[0]["id"] == "0_0"

    asyncio.run(manager.save({"type": "file", "content": "hi", "format": "text"}, "new.txt"))

    assert asyncio.run(checkpoints.list_checkpoints("new.txt")) == [
        {"id": V1_ID, "last_modified": V1_TIME},
    ]


def test_version_dates_are_datetimes(manager):
    # The API sends a datetime as ISO 8601. JupyterLab cannot read a bare Unix
    # timestamp, and silently drops its revert dialog.
    asyncio.run(manager.save({"type": "file", "content": "hi", "format": "text"}, "f.txt"))
    created = asyncio.run(manager.checkpoints.create_checkpoint(manager, "f.txt"))
    listed = asyncio.run(manager.checkpoints.list_checkpoints("f.txt"))

    assert created["last_modified"] == listed[0]["last_modified"] == V1_TIME


def test_restore_gives_reva_its_version_key_back(manager):
    asyncio.run(manager.save({"type": "file", "content": "hi", "format": "text"}, "f.txt"))
    (checkpoint,) = asyncio.run(manager.checkpoints.list_checkpoints("f.txt"))
    # Jupyter only routes a restore to the checkpoints when the id matches this.
    assert re.fullmatch(_checkpoint_id_regex, checkpoint["id"])

    asyncio.run(manager.restore_checkpoint(checkpoint["id"], "f.txt"))

    assert manager.client.checkpoint.restored == [V1_KEY]
