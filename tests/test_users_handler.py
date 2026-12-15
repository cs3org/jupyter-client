"""User and group search go through the extension's CS3 client."""

import json

import pytest
from cs3.identity.group.v1beta1.resources_pb2 import Group
from cs3.identity.user.v1beta1.resources_pb2 import User

pytest_plugins = ["pytest_jupyter.jupyter_server"]


# The server keeps Jupyter's own contents manager, which has no CS3 methods.
@pytest.fixture
def jp_server_config(patch_cs3):
    return {
        "ServerApp": {"jpserver_extensions": {"cs3_jupyter.server_extension": True}},
        "CS3Mixin": {"root_path": "/eos"},
    }


@pytest.fixture
def sharing(jp_serverapp):
    return jp_serverapp.web_app.settings["cs3_sharing_client"]


async def test_find_users(jp_fetch, sharing):
    sharing.find_users = lambda search, user_type=None: [User(display_name="Ada Lovelace")]

    r = await jp_fetch("cs3", "find", "users", params={"search": "ada"})

    assert [u["display_name"] for u in json.loads(r.body)["items"]] == ["Ada Lovelace"]


async def test_find_groups(jp_fetch, sharing):
    sharing.find_groups = lambda search, group_type: [Group(display_name="admins")]

    r = await jp_fetch("cs3", "find", "groups", params={"search": "adm"})

    assert [g["display_name"] for g in json.loads(r.body)["items"]] == ["admins"]
