"""
File-based Checkpoints implementations.
"""

from tornado.web import HTTPError
import base64
import datetime
from jupyter_server.services.contents.checkpoints import (
    AsyncCheckpoints,
)
from .cs3vfs.statuscodehandler import FileLockedError


# Jupyter routes a checkpoint id only if it matches [\w-]+, and reva's version
# keys have dots (EOS: "1789499741.c123cc9d"), so the id is the key in
# URL-safe base64 without padding.
def _checkpoint_id(version_key: str) -> str:
    return base64.urlsafe_b64encode(version_key.encode()).decode().rstrip("=")


def _version_key(checkpoint_id: str) -> str:
    padded = checkpoint_id + "=" * (-len(checkpoint_id) % 4)
    return base64.urlsafe_b64decode(padded).decode()


# Works through the contents manager (self.parent, which jupyter_server sets),
# so it shares the manager's CS3 connection, login and stat cache.
class CS3FileCheckpoints(AsyncCheckpoints):

    # If available, the CS3 backend/Reva creates checkpoints automatically,
    # meaning we don't need to create checkpoints and this has no real
    # action except for listing the existing checkpoints.
    async def create_checkpoint(self, contents_mgr, path):
        """Create a checkpoint."""
        os_path = contents_mgr._get_os_path(path)
        versions = contents_mgr.list_file_versions(os_path)
        # The versions have the following keys:
        # 'Key', 'Size', 'Mtime', 'Etag'
        # and we need to find the latest version based on Mtime
        if versions:
            latest_version = max(versions, key=lambda v: v.mtime)
            checkpoint_id = _checkpoint_id(latest_version.key)
            # A datetime, which the API sends as ISO 8601: JupyterLab cannot
            # read a bare Unix timestamp and silently drops the revert dialog.
            last_modified = datetime.datetime.fromtimestamp(latest_version.mtime, tz=datetime.UTC)
            return {
                "id": checkpoint_id,
                "last_modified": last_modified,
            }
        # Return a mock checkpoint if no versions exist, otherwise jupyter won't open the file.
        return self._get_mock_checkpoint(path, contents_mgr)



    # Restore reva checkpoint
    async def restore_checkpoint(self, contents_mgr, checkpoint_id, path):
        """Restore a checkpoint."""
        # "0_0" is the placeholder for files without reva versions yet;
        # there is nothing to restore.
        if checkpoint_id == "0_0":
            return
        try:
            version_key = _version_key(checkpoint_id)
        except ValueError:  # not base64, or not text
            self.no_such_checkpoint(path, checkpoint_id)  # raises a 404
        os_path = contents_mgr._get_os_path(path)
        try:
            contents_mgr.restore_file_version(os_path, version_key)
        except FileLockedError as e:
            raise HTTPError(423, f"{path} is locked") from e
        return

    # No need to construct info dict, reva handles versioning.
    async def checkpoint_model(self, checkpoint_id, os_path):
        """construct the info dict for a given checkpoint"""
        return

    # Renaming checkpoints is not needed, reva handles versioning.
    async def rename_checkpoint(self, checkpoint_id, old_path, new_path):
        """Rename a checkpoint from old_path to new_path."""
        return

    # Deleting checkpoints is not needed, reva handles versioning.
    async def delete_checkpoint(self, checkpoint_id, path):
        """delete a file's checkpoint"""
        return

    # Reva handles versioning, so list all versions as checkpoints.
    # Unlike the other methods, this one is not passed the contents manager.
    async def list_checkpoints(self, path):
        """list the checkpoints for a given file"""
        contents_mgr = self.parent
        os_path = contents_mgr._get_os_path(path)
        try:
            contents_mgr.lstat(os_path)
        ## We need to return a checkpoint here even if the file doesn't exist
        except OSError:
            return [self._get_mock_checkpoint(path, contents_mgr)]
        versions = contents_mgr.list_file_versions(os_path)
        checkpoints = []
        for version in versions:
            checkpoint_id = _checkpoint_id(version.key)
            last_modified = datetime.datetime.fromtimestamp(version.mtime, tz=datetime.UTC)
            checkpoints.append({
                "id": checkpoint_id,
                "last_modified": last_modified,
            })
        if not checkpoints:
            # Return a mock checkpoint if no versions exist, otherwise jupyter will panic.
            checkpoints.append(self._get_mock_checkpoint(path, contents_mgr))
        return checkpoints

    # a path for a checkpoint is just the file path in reva
    def checkpoint_path(self, checkpoint_id, path):
        """find the path to a checkpoint"""
        return path

    # Copied from SWAN upstream to create a mock checkpoint when no versions exist
    def _get_mock_checkpoint(self, path, contents_mgr):
        src_path = contents_mgr._get_os_path(path=path)
        # Jupyter will try create a checkpoint for a new file
        # and then list checkpoints, so we need to return something valid
        # even if the file isn't there yet in Reva.
        try:
            mtime = contents_mgr.lstat(src_path).st_mtime
        except Exception:
            mtime = datetime.datetime.now().timestamp()
        ts = datetime.datetime.fromtimestamp(mtime)
        return {
                "id": "0_0",
                "last_modified": ts.strftime('%Y-%m-%dT%H:%M:%S'),
            }

    # Error Handling
    def no_such_checkpoint(self, path, checkpoint_id):
        raise HTTPError(404, f"Checkpoint does not exist: {path}@{checkpoint_id}")
