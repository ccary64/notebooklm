import logging
from functools import wraps

from flask import request, current_app

log = logging.getLogger(__name__)


def init_app(app):
    """Called by Airflow on startup to register the auth backend."""
    pass


def requires_authentication(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return {"message": "Missing or invalid Authorization header"}, 401

        raw_token = auth_header.split(" ", 1)[1]
        security_manager = current_app.appbuilder.sm

        try:
            # Decodes and validates the token via our overridden
            # _decode_and_validate_azure_jwt — handles audience validation
            # and signature verification consistently with the UI login flow.
            # Returns: {username, email, first_name, last_name, role_keys}
            userinfo = security_manager.get_api_user_info(raw_token)
        except ValueError as exc:
            log.warning("Token audience validation failed: %s", exc)
            return {"message": "Invalid token audience"}, 401
        except Exception as exc:
            log.warning("Token validation failed: %s", exc)
            return {"message": "Invalid or expired token"}, 401

        if not userinfo.get("username"):
            return {"message": "Unable to determine identity from token"}, 401

        # auth_user_oauth handles user lookup, auto-provisioning, and role
        # sync via AUTH_ROLES_MAPPING in one call.
        user = security_manager.auth_user_oauth(userinfo, rotate_session_id=False)

        if user is None or not user.is_active:
            return {"message": "User not authorized"}, 403

        return f(*args, **kwargs)

    return decorated
