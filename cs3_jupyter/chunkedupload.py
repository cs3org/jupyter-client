"""
Chunked uploads for CS3, which cannot append to a file.

JupyterLab uploads every file over 1 MiB in chunks, and the upstream chunked
save writes the first one and appends every other one with open(path, "ab").
Appending through CS3 reads the whole file back and writes it all again, so
here the chunks are collected on the server and sent to CS3 once, as the last
one is appended. Until then the file in CS3 is left as it was (a new file is
created empty), so an abandoned upload does not truncate it, and EOS records
one version per upload instead of one per chunk.
"""

import io
import os
import tempfile
import time
from base64 import decodebytes
from contextlib import contextmanager, suppress

from tornado.web import HTTPError
from traitlets import Dict
from traitlets.config.configurable import LoggingConfigurable

# An upload is held in memory up to this size, then in a temporary file (in
# TMPDIR) that has no name on disk, so its space is freed when it is closed or
# the server exits.
UPLOAD_MEMORY_LIMIT = 16 * 1024 * 1024

# An upload with no chunk for this long was abandoned, and is dropped.
UPLOAD_IDLE_SECONDS = 600


class _Upload:
    """The local copy of an upload in progress."""

    def __init__(self) -> None:
        # Kept open across requests until the last chunk.
        self.file = tempfile.SpooledTemporaryFile(max_size=UPLOAD_MEMORY_LIMIT, prefix="cs3-upload-")  # noqa: SIM115
        self.starting = True  # saving the first chunk
        self.last = False  # saving the last chunk
        self.seen = time.monotonic()


class _ChunkedUploads(LoggingConfigurable):
    """What the async and the sync (hybrid) managers share."""

    _uploads = Dict()  # os_path -> _Upload

    def _before_chunk(self, model, path):
        """Set up for a chunk of an upload, and return its os_path."""
        chunk = model["chunk"]
        os_path = self._get_os_path(path.strip("/"))
        self._drop_idle_uploads()
        if chunk == 1:
            self._drop_upload(os_path)  # an upload of the same file that never finished
            self._uploads[os_path] = _Upload()
            return os_path
        upload = self._uploads.get(os_path)
        if upload is None:
            # The server restarted, the upload sat idle too long, or the client
            # skipped the first chunk: what the local copy held is gone.
            raise HTTPError(409, f"The upload of {path} was interrupted, upload the file again")
        upload.seen = time.monotonic()
        upload.last = chunk == -1
        return os_path

    def _after_chunk(self, os_path, saved):
        """Finish a chunk; a failed one ends the upload, as the client gives up too."""
        upload = self._uploads.get(os_path)
        if upload is None:
            return
        if saved:
            upload.starting = False
        else:
            self._drop_upload(os_path)

    def vfs_save_file(self, path, content, format):
        """Write a file, or keep the first chunk of an upload locally."""
        upload = self._uploads.get(path)
        if upload is None or not upload.starting:
            return super().vfs_save_file(path, content, format)
        upload.file.write(content.encode("utf8") if format == "text" else decodebytes(content.encode("ascii")))
        # The file stays as it is until the last chunk, but every chunk's reply
        # is the file's model, so a new file is created empty.
        if not self.vfs_exists(path):
            # FileExistsError: created since the (cached) stat, so leave it be.
            with suppress(FileExistsError):
                self.vfs_touch(path)
        return None

    @contextmanager
    def open(self, os_path, *args, **kwargs):
        mode = args[0] if args else kwargs.get("mode", "r")
        upload = self._uploads.get(os_path) if "a" in mode and "b" in mode else None
        if upload is None:
            with super().open(os_path, *args, **kwargs) as f:
                yield f
            return
        # A chunk of an upload. Taking the lock every chunk keeps it fresh,
        # and fails early if someone else holds it.
        self.ensure_write_lock(os_path)
        yield upload.file
        if upload.last:
            self._send_upload(os_path)

    def _send_upload(self, os_path):
        """Send the whole local copy of an upload to CS3 in one write."""
        with self._uploads.pop(os_path).file as f:
            size = f.seek(0, os.SEEK_END)
            f.seek(0)
            # requests would move a spooled file to disk just to read its
            # length, so an upload that stayed in memory is sent as bytes.
            body = io.BytesIO(f.read()) if size <= UPLOAD_MEMORY_LIMIT else f
            with self.perm_to_403(os_path):
                self.vfs_upload(os_path, body, size)

    def _drop_upload(self, os_path):
        upload = self._uploads.pop(os_path, None)
        if upload is not None:
            upload.file.close()

    def _drop_idle_uploads(self):
        cutoff = time.monotonic() - UPLOAD_IDLE_SECONDS
        for os_path, upload in list(self._uploads.items()):
            if upload.seen < cutoff:
                self.log.info(f"Dropping the abandoned upload of {os_path}")
                self._drop_upload(os_path)


class CS3ChunkedUploads(_ChunkedUploads):
    """Goes before the async contents manager, whose save and open it wraps."""

    async def save(self, model, path=""):
        if model.get("chunk") is None:
            return await super().save(model, path)
        os_path = self._before_chunk(model, path)
        saved = False
        try:
            result = await super().save(model, path)
            saved = True
            return result
        finally:
            self._after_chunk(os_path, saved)


class CS3HybridChunkedUploads(_ChunkedUploads):
    """Goes before the sync hybrid contents manager, whose save and open it wraps."""

    def save(self, model, path=""):
        if model.get("chunk") is None:
            return super().save(model, path)
        os_path = self._before_chunk(model, path)
        saved = False
        try:
            result = super().save(model, path)
            saved = True
            return result
        finally:
            self._after_chunk(os_path, saved)
