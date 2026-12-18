"""
CS3 status code handler and error mapping.

Authors: Rasmus Oscar Welander.
Emails: rasmus.oscar.welander@cern.ch.
"""

import errno
from logging import Logger

from cs3client.exceptions import (
    AuthenticationException,
    PermissionDeniedException,
    NotFoundException,
    AlreadyExistsException,
    FileLockedException,
    SecretNotSetException,
    UnimplementedException,
    UnavailableException,
)
from tornado import web


# Subclass of OSError so existing `except OSError` handlers keep working,
# while lock conflicts stay distinguishable from other storage errors.
# No errno is set, so perm_to_403 will not swallow it.
class FileLockedError(OSError):
    pass


# What users see when reva cannot be reached. The details go to the server log.
STORAGE_UNAVAILABLE = "The storage service cannot be reached right now. Please try again in a moment."


class StorageUnavailableError(web.HTTPError, ConnectionError):
    """Reva cannot be reached: an OSError and a 503 at the same time.

    As an OSError it goes through every `except OSError` like any other
    storage error, so the lock refresher, for one, logs it and carries on.
    Where nothing catches it, Jupyter's API handlers answer with its status
    and message, instead of a 500 "Unhandled error".
    """

    def __init__(self) -> None:
        web.HTTPError.__init__(self, 503, STORAGE_UNAVAILABLE)


# What users see when reva does not accept the token, even after reading it again.
STORAGE_AUTH_FAILED = "Permission denied: the storage service did not accept your credentials."


class StorageAuthError(web.HTTPError, PermissionError):
    """Reva does not accept the token, even after reading it again.

    A PermissionError and a 401 at the same time: it is still caught wherever
    the old PermissionError("Authentication failed") was, and where nothing
    catches it, Jupyter's API handlers answer with its status and message,
    instead of a 500 "Unhandled error". It has no errno, so perm_to_403 does
    not turn it into a 403.
    """

    def __init__(self) -> None:
        web.HTTPError.__init__(self, 401, STORAGE_AUTH_FAILED)


class StatusCodeHandler:
    def handle_errors(self, e: Exception, log: Logger | None = None) -> None:

        if isinstance(e, FileLockedException):
            raise FileLockedError("Resource is locked")
        if isinstance(e, AlreadyExistsException):
            raise FileExistsError("File already exists")
        if isinstance(e, UnimplementedException):
            raise NotImplementedError("Operation not implemented")
        if isinstance(e, NotFoundException):
            raise FileNotFoundError("No such file or directory")
        if isinstance(e, (AuthenticationException, SecretNotSetException)):
            raise StorageAuthError from e
        if isinstance(e, PermissionDeniedException):
            # EACCES lets perm_to_403 turn it into a 403.
            raise PermissionError(errno.EACCES, "Permission denied")
        if isinstance(e, ValueError):
            raise ValueError("Invalid input")
        if isinstance(e, UnavailableException):
            if log is not None:
                log.warning(f"Storage unavailable: {e}")
            raise StorageUnavailableError from e
        # Keep the original text: reva reports several conditions (notably a
        # missing file during a lock operation) as a generic internal error,
        # and the message is the only thing that says which.
        raise OSError(f"Unknown error occurred: {e}") from e


# The handlers call CS3 methods that leave cs3client exceptions untranslated.
class ErrorToHttpCode:
    def map_exception_to_http_code(self, e: Exception) -> int:
        if isinstance(e, FileLockedException):
            return 423  # Locked
        if isinstance(e, AlreadyExistsException):
            return 409  # Conflict
        if isinstance(e, UnimplementedException):
            return 501  # Not Implemented
        if isinstance(e, NotFoundException):
            return 404  # Not Found
        if isinstance(e, (AuthenticationException, SecretNotSetException)):
            return 401  # Unauthorized
        if isinstance(e, PermissionDeniedException):
            return 403  # Forbidden
        if isinstance(e, ValueError):
            return 400  # Bad Request
        if isinstance(e, UnavailableException):
            return 503  # Service Unavailable
        return 500  # Internal Server Error

    def message(self, e: Exception) -> str:
        """The text to show for `e`: cs3client's own, except when reva is unreachable or rejects the login."""
        if isinstance(e, UnavailableException):
            return STORAGE_UNAVAILABLE
        if isinstance(e, (AuthenticationException, SecretNotSetException)):
            return STORAGE_AUTH_FAILED
        return str(e)
