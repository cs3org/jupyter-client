"""
CS3 status code handler and error mapping.

Authors: Rasmus Oscar Welander.
Emails: rasmus.oscar.welander@cern.ch.
"""

import errno

from cs3client.exceptions import (
    AuthenticationException,
    PermissionDeniedException,
    NotFoundException,
    AlreadyExistsException,
    FileLockedException,
    SecretNotSetException,
    UnimplementedException,
)


# Subclass of OSError so existing `except OSError` handlers keep working,
# while lock conflicts stay distinguishable from other storage errors.
# No errno is set, so perm_to_403 will not swallow it.
class FileLockedError(OSError):
    pass


# The token is the problem (expired, or not read yet), not the permissions:
# the only failure worth re-reading the token file and retrying for.
class CS3AuthError(PermissionError):
    pass


class StatusCodeHandler:
    def handle_errors(self, e: Exception) -> None:

        if isinstance(e, FileLockedException):
            raise FileLockedError("Resource is locked")
        if isinstance(e, AlreadyExistsException):
            raise FileExistsError("File already exists")
        if isinstance(e, UnimplementedException):
            raise NotImplementedError("Operation not implemented")
        if isinstance(e, NotFoundException):
            raise FileNotFoundError("No such file or directory")
        if isinstance(e, (AuthenticationException, SecretNotSetException)):
            raise CS3AuthError("Authentication failed")
        if isinstance(e, PermissionDeniedException):
            # EACCES lets perm_to_403 turn it into a 403.
            raise PermissionError(errno.EACCES, "Permission denied")
        if isinstance(e, ValueError):
            raise ValueError("Invalid input")
        # Keep the original text: reva reports several conditions (notably a
        # missing file during a lock operation) as a generic internal error,
        # and the message is the only thing that says which.
        raise OSError(f"Unknown error occurred: {e}") from e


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
        return 500  # Internal Server Error
