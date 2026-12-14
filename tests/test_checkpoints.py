"""Checkpoints work through the contents manager's CS3 client and stat cache."""

import asyncio
from types import SimpleNamespace

import pytest

from cs3_jupyter.cs3largefilemanager import CS3LargeFileManager

from conftest import DIR, make_manager

ROOT = "/fakeroot"


@pytest.fixture
def manager(patch_cs3):
    patch_cs3.files[ROOT] = DIR
    manager = make_manager(CS3LargeFileManager, patch_cs3, root_path=ROOT)
    version = SimpleNamespace(key="v1", mtime=1700000000)
    manager.client.checkpoint = SimpleNamespace(
        list_file_versions=lambda token, resource: [version],
    )
    return manager


def test_list_checkpoints_sees_a_file_the_manager_just_saved(manager):
    checkpoints = manager.checkpoints
    # Missing file: the placeholder checkpoint, and "not found" is now cached.
    assert asyncio.run(checkpoints.list_checkpoints("new.txt"))[0]["id"] == "0_0"

    asyncio.run(manager.save({"type": "file", "content": "hi", "format": "text"}, "new.txt"))

    assert asyncio.run(checkpoints.list_checkpoints("new.txt")) == [
        {"id": "v1", "last_modified": "1700000000"},
    ]
