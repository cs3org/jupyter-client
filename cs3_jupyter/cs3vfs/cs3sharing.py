"""
CS3 operations for sharing.

Authors: Rasmus Oscar Welander.
Emails: rasmus.oscar.welander@cern.ch.
"""

from tornado import web
from .utils import resource_from_path, retry_on_auth_failure


class CS3Sharing:
    """
    CS3 operations for sharing.

    Only the server extension's handlers use these, and they map cs3client
    exceptions to HTTP codes themselves, so errors are not translated here.
    """
    @retry_on_auth_failure
    def create_share(self, path: str, opaque_id: str, idp: str, role: str, grantee_type: str) -> None:
        """Create a share for a given resource to a target user."""
        resource = resource_from_path(path)
        # We need the resource info for creating the share
        resource_info = self.client.file.stat(
            self.auth.get_token(),
            resource,
        )
        if resource_info is None:
            raise web.HTTPError(404, f"Resource not found: {path}")
        return self.client.share.create_share(
            self.auth.get_token(),
            resource_info,
            opaque_id,
            idp,
            role,
            grantee_type,
        )

    # This is when we want to list shares for a specific resource, such as
    # who we have shared a specific file with.
    @retry_on_auth_failure
    def list_existing_shares_by_resource(self, path) -> list[dict]:
        """List existing shares for a given resource."""
        resource = resource_from_path(path)
        # We need to use the resource ID filter to get shares for a specific resource the path is not enough.
        resource_info = self.client.file.stat(self.auth.get_token(), resource)
        filter = self.client.share.create_share_filter(filter_type="TYPE_RESOURCE_ID", resource_id=resource_info.id)
        result = self.client.share.list_existing_shares(
            self.auth.get_token(),
            filter_list=[filter],
        )
        return result if result is not None else []

    @retry_on_auth_failure
    # This is when we want to list "shared by me" shares
    def list_existing_shares_by_creator(self, creator_idp: str, creator_opaque_id: str) -> list[dict]:
        """List existing shares created by a user."""
        filter = self.client.share.create_share_filter(filter_type="TYPE_CREATOR", creator_opaque_id=creator_opaque_id, creator_idp=creator_idp)
        result = self.client.share.list_existing_shares(
            self.auth.get_token(),
            [filter],
        )
        return result if result is not None else []

    @retry_on_auth_failure
    def remove_share(self, share_id: str) -> None:
        """Remove a share by its ID."""
        self.client.share.remove_share(
            self.auth.get_token(),
            opaque_id=share_id,
        )

    @retry_on_auth_failure
    def update_share(self, share_id: str, role: str | None = None, display_name: str | None = None) -> None:
        """Update a shares role/display name by using its unique ID."""
        return self.client.share.update_share(
            self.auth.get_token(),
            role=role,
            opaque_id=share_id,
            display_name=display_name,
        )

    @retry_on_auth_failure
    def list_received_existing_shares(self) -> list[dict]:
        """List existing received shares."""
        result = self.client.share.list_received_existing_shares(
            self.auth.get_token(),
        )
        return result if result is not None else []

    @retry_on_auth_failure
    def update_received_share(self, share_id: str, hidden: bool) -> None:
        """Update a received shares state by using its unique ID."""
        state = "SHARE_STATE_ACCEPTED" if not hidden else "SHARE_STATE_REJECTED"
        self.client.share.update_received_share(
            self.auth.get_token(),
            share_id,
            state,
        )

    @retry_on_auth_failure
    def create_public_share(self, path: str, role: str, password: str | None = None, expiration: str | None = None,
                            description: str | None = None, internal: bool = False, notify_uploads: bool = False,
                            notify_uploads_extra_recipients: list | None = None) -> dict:
        """Create a public share for a given resource."""
        resource = resource_from_path(path)
        resource_info = self.client.file.stat(
            self.auth.get_token(),
            resource,
        )
        if resource_info is None:
            raise web.HTTPError(404, f"Resource not found: {path}")
        return self.client.share.create_public_share(
            self.auth.get_token(),
            resource_info,
            role=role,
            password=password,
            expiration=expiration,
            description=description,
            internal=internal,
            notify_uploads=notify_uploads,
            notify_uploads_extra_recipients=notify_uploads_extra_recipients,
        )

    @retry_on_auth_failure
    def list_existing_public_shares_by_creator(self, creator_idp: str, creator_opaque_id: str) -> list[dict]:
        """List existing public shares by creator."""
        filter = self.client.share.create_public_share_filter(filter_type="TYPE_CREATOR", creator_idp=creator_idp, creator_opaque_id=creator_opaque_id)
        result = self.client.share.list_existing_public_shares(
            self.auth.get_token(),
            [filter],
        )
        return result if result is not None else []

    @retry_on_auth_failure
    def list_existing_public_shares_by_resource(self, path: str) -> list[dict]:
        """List existing public shares for a given resource."""
        resource = resource_from_path(path)
        resource_info = self.client.file.stat(self.auth.get_token(), resource)
        filter = self.client.share.create_public_share_filter(filter_type="TYPE_RESOURCE_ID", resource_id=resource_info.id)
        result = self.client.share.list_existing_public_shares(
            self.auth.get_token(),
            filter_list=[filter],
        )
        return result if result is not None else []

    @retry_on_auth_failure
    def update_public_share(self, share_id: str, type: str,role: str | None = None, password: str | None = None,
                            expiration: str | None = None, description: str | None = None,
                            notify_uploads: bool | None = None, display_name: str | None = None,  notify_uploads_extra_recipients: list | None = None) -> None:
        """Update a public share by its ID."""
        return self.client.share.update_public_share(
            self.auth.get_token(),
            type=type,
            role=role,
            opaque_id=share_id,
            password=password,
            expiration=expiration,
            description=description,
            notify_uploads=notify_uploads,
            display_name=display_name,
            notify_uploads_extra_recipients=notify_uploads_extra_recipients,
        )

    @retry_on_auth_failure
    def remove_public_share(self, share_id: str) -> None:
        """Remove a public share by its ID."""
        self.client.share.remove_public_share(
            self.auth.get_token(),
            opaque_id=share_id,
        )
