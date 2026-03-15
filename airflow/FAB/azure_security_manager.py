import jwt

from typing import Any, Dict, List
from airflow.providers.fab.auth_manager.models import User
from airflow.providers.fab.auth_manager.security_manager.override import (
    AirflowSecurityManagerOverride,
)
from flask import request
from flask_appbuilder.constants import MICROSOFT_KEY_SET_URL


class AzureSecurityManager(AirflowSecurityManagerOverride):

    def _get_microsoft_jwks(self) -> List[Dict[str, Any]]:
        import requests

        # https://github.com/dpgaspar/Flask-AppBuilder/blob/master/flask_appbuilder/security/manager.py#L769
        # When using application id, the hardcoded Microsoft key set URL is used. When using resource,
        # the key set URL can be configured via client_kwargs.
        jwks_uri = self.oauth_remotes["azure"].client_kwargs.get(
            "jwks_uri", MICROSOFT_KEY_SET_URL
        )
        return requests.get(jwks_uri, timeout=30).json()

    def _decode_and_validate_azure_jwt(self, id_token: str) -> Dict[str, str]:
        verify_signature = self.oauth_remotes["azure"].client_kwargs.get(
            "verify_signature", False
        )
        if verify_signature:
            from authlib.jose import JsonWebKey, jwt as authlib_jwt

            # https://github.com/dpgaspar/Flask-AppBuilder/blob/master/flask_appbuilder/security/manager.py#L779
            # Validate the aud when using a resource other than the default microsoft resource
            resource = self.oauth_remotes["azure"].client_kwargs.get("resource")
            claim_options = (
                {"aud": {"essential": True, "value": resource}} if resource else {}
            )

            keyset = JsonWebKey.import_key_set(self._get_microsoft_jwks())
            claims = authlib_jwt.decode(
                id_token,
                keyset,
                claims_options=claim_options,
            )
            claims.validate()
            return claims

        return jwt.decode(id_token, options={"verify_signature": False})

    def get_api_user_info(self, id_token) -> dict:

        me = self._decode_and_validate_azure_jwt(id_token)
        # https://learn.microsoft.com/en-us/azure/active-directory/develop/id-token-claims-reference#payload-claims
        return {
            # To keep backward compatibility with previous versions
            # of FAB, we use upn if available, otherwise we use email
            "email": me["upn"] if "upn" in me else me.get("email", "spn@spn.com"),
            "first_name": me.get("given_name", "spn"),
            "last_name": me.get("family_name", "spn"),
            "username": me.get("oid") or me["appid"],
            "role_keys": me.get("roles", []),
        }

    def get_remote_user_info(self) -> dict:
        return {
            "email": request.headers.get("X-Auth-Request-Email", ""),
            "first_name": request.headers.get("X-Auth-Request-First-Name", ""),
            "last_name": request.headers.get("X-Auth-Request-Last-Name", ""),
            "username": request.headers.get("X-Auth-Request-User", ""),
            "role_keys": [
                r.strip()
                for r in request.headers.get("X-Auth-Request-Roles", "").split(",")
                if r.strip()
            ],
        }

    def auth_user_remote_user(self, username) -> User | None:
        """
        REMOTE_USER user Authentication.

        :param username: user's username for remote auth
        """
        # Look up or auto-provision the FAB user
        userinfo = self.get_remote_user_info()
        if not userinfo.get("username"):
            return None
        return self.auth_user_oauth(userinfo, rotate_session_id=False)
