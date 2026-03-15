# Airflow FAB Authentication with Azure AD: A Complete Guide for 2.10 and 3.x

> **Scope:** This article covers Flask-AppBuilder (FAB) authentication for Apache Airflow 2.10 and the Airflow 3.x series using Azure Active Directory (Entra ID). It covers direct OAuth2 integration, oauth2-proxy as a sidecar, group-to-role mapping, SPN app roles, using your own SPN as a resource server, JWT structure, `webserver_config.py` patterns, and environment variable–driven configuration. API authentication (user tokens and SPN client credentials) is also fully addressed.

---

## Table of Contents

1. [Background: FAB Auth in Airflow 2.10 vs 3.x](#background)
2. [Azure App Registration: Users, SPNs, and App Roles](#azure-app-registration)
3. [JWT Structure and What to Expect](#jwt-structure)
4. [Direct OAuth2: `webserver_config.py` for 2.10 and 3.x](#direct-oauth2)
5. [Using oauth2-proxy as a Frontend Gateway](#oauth2-proxy)
6. [Group-to-Role Mapping](#group-to-role-mapping)
7. [API Authentication: Users and SPNs](#api-authentication)
8. [Session Configuration and Expiry](#session-configuration)
9. [Environment Variable–Driven Configuration](#environment-variables)
10. [Key Differences Between 2.10 and 3.x](#version-differences)
11. [Troubleshooting Checklist](#troubleshooting)

---

## 1. Background: FAB Auth in Airflow 2.10 vs 3.x {#background}

Apache Airflow's web UI is built on Flask-AppBuilder (FAB), which provides its own authentication manager. In Airflow 2.10.x, authentication is controlled almost entirely through `webserver_config.py`, with FAB's `AUTH_TYPE`, OAuth provider registration, and role mappings all living in one file.

Airflow 3.x introduces a formal `AuthManager` abstraction. FAB remains available as the `FabAuthManager`, but the architecture separates web UI auth from API auth more cleanly. Airflow 3.x also ships with a new `SimpleAuthManager` (dev/testing only) and lays the groundwork for pluggable auth managers. For production Azure SSO, FAB is still the go-to in both versions — the configuration is largely the same, but the 3.x path adds `[core] auth_manager` as a first-class config key.

**Key packages:**

```bash
apache-airflow[fab]           # Airflow 2.10 with FAB
apache-airflow-providers-fab  # Airflow 3.x FAB provider (separate install)
apache-airflow[google]        # Not needed for Azure; included for contrast
```

In Airflow 3.x, install the provider explicitly:

```bash
pip install apache-airflow-providers-fab==1.x.x
```

---

## 2. Azure App Registration: Users, SPNs, and App Roles {#azure-app-registration}

### 2.1 Create the Airflow App Registration

In Entra ID (Azure AD), create a new App Registration that will serve as the **resource server** — this is the identity Airflow presents to users and downstream clients.

```text
Name:          airflow-platform
Supported account types: Single tenant (your org)
Redirect URIs: https://airflow.example.com/oauth-authorized/azure
               https://airflow.example.com/login  (for oauth2-proxy variant)
```

After creation, note:

- **Application (client) ID** — this is your `AZURE_APPLICATION_ID`
- **Directory (tenant) ID** — this is your `AZURE_TENANT_ID`
- **Object ID** — used for role assignments

### 2.2 Define App Roles

App roles allow you to model Airflow's role hierarchy inside the App Registration itself. Users and SPNs can be assigned these roles directly, and Azure will include them in the token's `roles` claim.

In the **App Roles** blade, create:

| Display Name | Value | Description | Allowed Member Types |
| --- | --- | --- | --- |
| Airflow Admin | `Airflow.Admin` | Full Airflow admin | Users/Groups + Applications |
| Airflow Op | `Airflow.Op` | Can trigger DAGs | Users/Groups + Applications |
| Airflow User | `Airflow.User` | Read and trigger access | Users/Groups + Applications |
| Airflow Viewer | `Airflow.Viewer` | Read-only | Users/Groups + Applications |
| Airflow Public | `Airflow.Public` | Minimal public access | Users/Groups + Applications |

Setting "Allowed Member Types" to both **Users/Groups** and **Applications** is what enables SPN clients to receive these roles in their tokens.

### 2.3 Expose the API (Resource Server Configuration)

To use your own SPN as the resource server, you must expose an API scope. In the **Expose an API** blade:

1. Set the **Application ID URI**: `api://<AZURE_APPLICATION_ID>` (Azure default) or a custom URI like `api://airflow-platform`
2. Add a scope:
   - Scope name: `access_as_user`
   - Who can consent: Admins and users
   - Display name: Access Airflow as user

This URI (`api://airflow-platform`) becomes the `audience` (`aud`) claim in tokens issued for this resource. When your FAB OAuth config sets `AUDIENCE`, it must match this URI exactly — otherwise token validation will fail.

### 2.4 Assign App Roles to Azure Groups

In the **Enterprise Application** blade (different from App Registration):

1. Navigate to **Users and groups**
2. Add assignment: select an Azure AD group (e.g., `sg-airflow-admins`) → select role `Airflow.Admin`
3. Repeat for other groups and roles

When a member of `sg-airflow-admins` logs in, Azure will include `"roles": ["Airflow.Admin"]` in the access token.

### 2.5 Add App Roles to a Service Principal (SPN)

For a pipeline SPN (e.g., `spn-data-platform`) to call the Airflow API with the `Airflow.Op` role:

```bash
# Get the SPN's object ID
az ad sp show --id "spn-data-platform" --query id -o tsv

# Get the resource server's service principal object ID
az ad sp show --id "<AZURE_APPLICATION_ID>" --query id -o tsv

# Get the app role ID for Airflow.Op
az ad app show --id "<AZURE_APPLICATION_ID>" \
  --query "appRoles[?value=='Airflow.Op'].id" -o tsv

# Assign the role
az rest --method POST \
  --uri "https://graph.microsoft.com/v1.0/servicePrincipals/<SPN_OBJECT_ID>/appRoleAssignments" \
  --body '{
    "principalId": "<SPN_OBJECT_ID>",
    "resourceId": "<RESOURCE_SP_OBJECT_ID>",
    "appRoleId": "<APP_ROLE_ID_FOR_AIRFLOW_OP>"
  }'
```

After this assignment, when `spn-data-platform` requests a token with audience `api://airflow-platform`, the `roles` claim will contain `["Airflow.Op"]`.

### 2.6 Create a Client Secret for Airflow

In the App Registration's **Certificates & secrets** blade, create a client secret. Store it in Azure Key Vault and inject it as an environment variable — never hardcode it in `webserver_config.py`.

---

## 3. JWT Structure and What to Expect {#jwt-structure}

Understanding the token structure is essential for debugging FAB role mapping. Since the oauth config uses the v2 endpoints (`/oauth2/v2.0/token`, `/oauth2/v2.0/authorize`), Azure issues v2 tokens. These use `https://login.microsoftonline.com/{tenant}/v2.0` as the issuer and include the standard OIDC claims.

### 3.1 ID Token (User Login)

The ID token is what FAB receives and decodes via `_decode_and_validate_azure_jwt`. With v2 endpoints the issuer is `https://login.microsoftonline.com/{tenant}/v2.0` and the `aud` is the Application ID:

```json
{
  "aud": "<AZURE_APPLICATION_ID>",
  "iss": "https://login.microsoftonline.com/<AZURE_TENANT_ID>/v2.0",
  "iat": 1718000000,
  "nbf": 1718000000,
  "exp": 1718003600,
  "upn": "jane.smith@company.onmicrosoft.com",
  "email": "jane.smith@example.com",
  "given_name": "Jane",
  "family_name": "Smith",
  "oid": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "sub": "abc123...",
  "tid": "<AZURE_TENANT_ID>",
  "ver": "2.0",
  "roles": [
    "Airflow.Admin"
  ]
}
```

FAB maps these claims as follows: `oid` → username, `upn` → email (falling back to `email`), `given_name` → first name, `family_name` → last name, `roles` → `role_keys` for `AUTH_ROLES_MAPPING`.

> **Note on `groups`:** The `groups` claim (containing group Object IDs) is only present if explicitly enabled in the App Registration manifest via `groupMembershipClaims`, and only when the user is in fewer than ~200 groups. For role mapping, App Roles via the `roles` claim are strongly preferred — see Section 6.

### 3.2 Access Token (SPN Client Credentials Flow)

When an SPN authenticates using the client credentials flow (`grant_type=client_credentials`), the token looks like:

```json
{
  "aud": "<AZURE_APPLICATION_ID>",
  "iss": "https://login.microsoftonline.com/<AZURE_TENANT_ID>/v2.0",
  "iat": 1718000000,
  "nbf": 1718000000,
  "exp": 1718003600,
  "appid": "<SPN_CLIENT_ID>",
  "appidacr": "1",
  "oid": "<SPN_OBJECT_ID>",
  "sub": "<SPN_OBJECT_ID>",
  "tid": "<AZURE_TENANT_ID>",
  "ver": "2.0",
  "roles": [
    "Airflow.Op"
  ]
}
```

Key differences from the user token:

- No `upn`, `given_name`, `family_name` — SPNs have no personal identity claims
- `appid` identifies the calling SPN's client ID
- `roles` reflects the App Role assignments made directly to the SPN in Section 2.5
- SPNs authenticate via the API only — they never go through the FAB login flow

### 3.3 Token for User Accessing API with `access_as_user` Scope

When a human user calls the Airflow API using a delegated access token:

```json
{
  "aud": "<AZURE_APPLICATION_ID>",
  "iss": "https://login.microsoftonline.com/<AZURE_TENANT_ID>/v2.0",
  "upn": "jane.smith@company.onmicrosoft.com",
  "email": "jane.smith@example.com",
  "given_name": "Jane",
  "family_name": "Smith",
  "oid": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "scp": "access_as_user",
  "roles": ["Airflow.Admin"],
  "tid": "<AZURE_TENANT_ID>",
  "ver": "2.0"
}
```

The `scp` (scope) claim confirms delegated access. The API auth backend must handle both `scp`-based (user) and `roles`-only (SPN) tokens.

---

## 4. Direct OAuth2: `webserver_config.py` for 2.10 and 3.x {#direct-oauth2}

### 4.1 Airflow 2.10 — `webserver_config.py`

```python
# webserver_config.py — Airflow 2.10

import os
from flask_appbuilder.security.manager import AUTH_OAUTH

# ─── Auth type ────────────────────────────────────────────────────────────────
AUTH_TYPE = AUTH_OAUTH

# Allow user self-registration on first login (creates account if it doesn't exist)
AUTH_USER_REGISTRATION = True

# Default role assigned to new users at first login before role sync runs
AUTH_USER_REGISTRATION_ROLE = "Public"

# ─── Provider registration ────────────────────────────────────────────────────
OAUTH_PROVIDERS = [
    {
        "name": "azure",
        "icon": "fa-windows",
        "token_key": "access_token",
        "remote_app": {
            "client_id":     os.environ.get("AZURE_APPLICATION_ID"),
            "client_secret": os.environ.get("AZURE_SECRET"),
            # api_base_url is the base for relative endpoint resolution by Authlib.
            "api_base_url": (
                f"https://login.microsoftonline.com/"
                f"{os.environ.get('AZURE_TENANT_ID')}/oauth2/v2.0"
            ),
            "request_token_url": None,
            "access_token_url": (
                f"https://login.microsoftonline.com/"
                f"{os.environ.get('AZURE_TENANT_ID')}/oauth2/v2.0/token"
            ),
            "authorize_url": (
                f"https://login.microsoftonline.com/"
                f"{os.environ.get('AZURE_TENANT_ID')}/oauth2/v2.0/authorize"
            ),
            "client_kwargs": {
                # Standard OIDC scopes — claims like upn, given_name, family_name,
                # oid and roles are included automatically by Azure based on the
                # App Registration configuration, not by requesting them as scopes.
                "scope": "email profile openid",
                # Optional: set resource to enable audience validation when
                # verify_signature=True. Must match the aud claim in the token.
                # "resource": os.environ.get("AIRFLOW_AZURE_AUDIENCE"),
                # Optional: controls whether Authlib verifies the JWT signature
                # on the token returned by Azure. Defaults to False in FAB's
                # built-in Azure handler. Set to True in production to validate
                # the token signature against Azure's JWKS endpoint.
                # "verify_signature": True,
            },
        },
    }
]

# ─── Role mapping ─────────────────────────────────────────────────────────────
# Maps Azure App Role values to Airflow FAB role names.
# FAB reads the 'roles' claim from the token and looks up this map.
AUTH_ROLES_MAPPING = {
    "Airflow.Admin":  ["Admin"],
    "Airflow.Op":     ["Op"],
    "Airflow.User":   ["User"],
    "Airflow.Viewer": ["Viewer"],
    "Airflow.Public": ["Public"],
}

# Sync roles on every login (not just first login)
AUTH_ROLES_SYNC_AT_LOGIN = True

# ─── Session / cookie / security ──────────────────────────────────────────────
# All session and cookie settings are driven via AIRFLOW__WEBSERVER__* env vars.
# See Section 9 for the full list — nothing needs to be set here.
```

### 4.2 Custom Security Manager (2.10.4+ and 3.x)

`AirflowSecurityManagerOverride` is available from Airflow 2.10.4 onwards — it is not a 3.x-only addition. For most deployments **you do not need a custom security manager at all**. FAB's built-in Azure handler already does the right thing:

```python
# What FAB does internally for the azure provider — you do NOT need to replicate this
{
    "email":      me["upn"] if "upn" in me else me["email"],
    "first_name": me.get("given_name", ""),
    "last_name":  me.get("family_name", ""),
    "username":   me["oid"],          # object ID, stable across UPN changes
    "role_keys":  me.get("roles", []),
}
```

Note that FAB uses `oid` (the Azure object ID) as the username, which is stable even if a user's UPN changes. `role_keys` is populated directly from the `roles` claim, which is what `AUTH_ROLES_MAPPING` then maps to Airflow roles.

The custom security manager below extends FAB's Azure handler to add proper audience validation, SPN support via `get_api_user_info`, and the Envoy header-based remote user flow via `get_remote_user_info`. This single class covers all three auth paths — UI login, API (JWT), and oauth2-proxy (remote user):

```python
# webserver_config.py — custom security manager (2.10.4+ and 3.x)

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

    def get_api_user_info(self, id_token: str) -> dict:
        me = self._decode_and_validate_azure_jwt(id_token)
        # https://learn.microsoft.com/en-us/azure/active-directory/develop/id-token-claims-reference#payload-claims
        return {
            # To keep backward compatibility with previous versions
            # of FAB, we use upn if available, otherwise we use email
            "email":      me["upn"] if "upn" in me else me.get("email", "spn@spn.com"),
            "first_name": me.get("given_name", "spn"),
            "last_name":  me.get("family_name", "spn"),
            "username":   me.get("oid") or me["appid"],
            "role_keys":  me.get("roles", []),
        }

    def get_remote_user_info(self) -> dict:
        return {
            "email":      request.headers.get("X-Auth-Request-Email", ""),
            "first_name": request.headers.get("X-Auth-Request-First-Name", ""),
            "last_name":  request.headers.get("X-Auth-Request-Last-Name", ""),
            "username":   request.headers.get("X-Auth-Request-User", ""),
            "role_keys":  [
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
        userinfo = self.get_remote_user_info()
        if not userinfo.get("username"):
            return None
        return self.auth_user_oauth(userinfo, rotate_session_id=False)


CUSTOM_SECURITY_MANAGER = AzureSecurityManager
```

> **Note on audience validation:** When `verify_signature=True`, audience is validated against `resource` in `client_kwargs`. With v2 endpoints and no `resource` set, audience validation is skipped — add `"resource": os.environ["AIRFLOW_AZURE_AUDIENCE"]` to `client_kwargs` if you want to enforce it.

---

## 5. Using oauth2-proxy as a Frontend Gateway {#oauth2-proxy}

There are two distinct ways to use oauth2-proxy with Airflow. It is important to understand which one you are implementing before configuring `webserver_config.py`:

**Mode A — FAB owns the OAuth flow, oauth2-proxy is an ext_authz gate.** FAB's own `/login` redirects to Azure, Azure redirects back to FAB. oauth2-proxy runs as an Envoy ext_authz filter and validates every non-login request, but does not own the login flow itself. Airflow stays on `AUTH_OAUTH`. This mode is more complex to set up because both FAB and oauth2-proxy need their own Azure app registrations or at least redirect URIs.

**Mode B — oauth2-proxy owns the OAuth flow, Airflow trusts Envoy-injected headers.** oauth2-proxy handles the full Azure redirect dance and issues its own session cookie. The EnvoyFilter strips incoming identity headers then calls oauth2-proxy's `/oauth2/auth` on every request. On success, oauth2-proxy's response headers (`X-Auth-Request-User`, `X-Auth-Request-Email`, etc.) are injected into the upstream request by Envoy before it reaches Airflow. Because Envoy is the only source of those headers — the strip filter removes anything the client sends — Airflow can safely use `AUTH_REMOTE_USER` and trust them completely. This is the cleaner pattern and the one described in this section.

### 5.1 Architecture (Mode B)

```text
Browser ──HTTPS──► Istio IngressGateway
                        │
              ┌─────────┴──────────┐
         /oauth2/*              /*
              │                    │
              ▼                    ▼
        oauth2-proxy        EnvoyFilter (sidecar)
        (owns Azure            1. strips X-Auth-Request-* from client
         redirect +            2. calls oauth2-proxy /oauth2/auth
         cookie issue)         3. on 200: injects identity headers
                                   │
                                   ▼
                            Airflow Webserver
                         AUTH_REMOTE_USER — trusts
                         Envoy-injected headers only
```

Because the EnvoyFilter strip filter removes all `X-Auth-Request-*` headers before the auth check runs, the only possible source of those headers reaching Airflow is oauth2-proxy's authorisation response forwarded by Envoy. This trust chain is what makes `AUTH_REMOTE_USER` safe here.

### 5.2 oauth2-proxy Configuration

In Mode B, oauth2-proxy owns the full login flow so `upstreams` is set to `static://200` — it returns 200 on a successful auth check and lets Istio handle the actual routing to Airflow.

```ini
# oauth2-proxy.cfg (Mode B — owns login flow, Istio handles routing)

## Provider
provider = "oidc"
oidc_issuer_url = "https://login.microsoftonline.com/<AZURE_TENANT_ID>/v2.0"
client_id = "<AZURE_APPLICATION_ID>"
client_secret = "<AZURE_SECRET>"

## Redirect — points back to oauth2-proxy, not to Airflow directly
redirect_url = "https://airflow.example.com/oauth2/callback"

## Scopes — standard OIDC scopes; roles claim comes from App Role assignments
scope = "openid email profile"

## Audience validation
oidc_extra_audiences = ["api://airflow-platform", "<AZURE_APPLICATION_ID>"]

## Identity headers injected into every authenticated upstream request by Envoy.
## set_xauthrequest enables X-Auth-Request-User, X-Auth-Request-Email,
## and X-Auth-Request-Roles (populated from the 'roles' claim in the token).
set_xauthrequest = true
pass_user_headers = true

# Headers oauth2-proxy sets on a 200 auth check response (Envoy forwards these):
#   X-Auth-Request-User   → preferred_username
#   X-Auth-Request-Email  → email
#   X-Auth-Request-Roles  → comma-separated App Role values from the 'roles' claim

## Session cookie
cookie_name = "_oauth2_proxy"
cookie_secure = true
cookie_httponly = true
cookie_samesite = "lax"
cookie_expire = "8h"
cookie_refresh = "1h"
cookie_secret = "<32-byte-random-base64>"  # openssl rand -base64 32

## Restrict to your tenant domain
email_domains = ["example.com"]

## Static upstream — auth only, Istio routes to Airflow
upstreams = ["static://200"]

## Health check passthrough
skip_auth_routes = ["^/health$"]

## Required: /oauth2/auth must not redirect, it's called by Envoy not a browser
skip_provider_button = true
```

### 5.3 Airflow `webserver_config.py` for Mode B (AUTH_REMOTE_USER)

The EnvoyFilter strip filter removes spoofed headers before the auth check, and ext_authz injects the real identity headers from oauth2-proxy on the way through. Airflow just needs to trust them.

`AUTH_REMOTE_USER_ENV_VAR` tells FAB which WSGI environ key carries the username. WSGI normalises HTTP headers by uppercasing, replacing hyphens with underscores, and prefixing with `HTTP_` — so `X-Auth-Request-User` becomes `HTTP_X_AUTH_REQUEST_USER`.

The `AzureSecurityManager` from Section 4.2 already implements `get_remote_user_info` and `auth_user_remote_user`, so no separate class is needed here. The full `webserver_config.py` for Mode B uses the same security manager as the direct OAuth flow:

```python
# webserver_config.py — Mode B, AUTH_REMOTE_USER backed by Envoy-injected headers

import jwt
import os
from typing import Any, Dict, List
from flask_appbuilder.security.manager import AUTH_REMOTE_USER
from airflow.providers.fab.auth_manager.models import User
from airflow.providers.fab.auth_manager.security_manager.override import (
    AirflowSecurityManagerOverride,
)
from flask import request
from flask_appbuilder.constants import MICROSOFT_KEY_SET_URL

AUTH_TYPE                = AUTH_REMOTE_USER
AUTH_REMOTE_USER_ENV_VAR = "HTTP_X_AUTH_REQUEST_USER"
AUTH_USER_REGISTRATION   = True
AUTH_USER_REGISTRATION_ROLE = "Public"

AUTH_ROLES_MAPPING = {
    "Airflow.Admin":  ["Admin"],
    "Airflow.Op":     ["Op"],
    "Airflow.User":   ["User"],
    "Airflow.Viewer": ["Viewer"],
    "Airflow.Public": ["Public"],
}
AUTH_ROLES_SYNC_AT_LOGIN = True

# AzureSecurityManager — see Section 4.2 for full implementation.
# get_remote_user_info and auth_user_remote_user are already defined there.
# Paste or import the full class here.
CUSTOM_SECURITY_MANAGER = AzureSecurityManager
```

#### Gunicorn Forwarded-Allow-IPs

`AUTH_REMOTE_USER_ENV_VAR` tells FAB which WSGI environ key to read. Gunicorn maps incoming HTTP headers into the WSGI environ automatically with the `HTTP_` prefix, so `X-Auth-Request-User` arrives as `HTTP_X_AUTH_REQUEST_USER`. However Gunicorn will only trust and forward headers from upstream proxies whose IPs are in `FORWARDED_ALLOW_IPS` — without this, it may strip the injected headers before they reach the WSGI app.

Since the upstream is the Envoy sidecar (localhost from Gunicorn's perspective), set this via the `AIRFLOW__WEBSERVER__FORWARDER_ALLOW_IPS` env var:

```bash
# The Envoy sidecar is always localhost relative to the Gunicorn process.
# Setting * trusts all upstream IPs — acceptable inside the mesh since
# the EnvoyFilter strip filter already prevents client header injection.
AIRFLOW__WEBSERVER__FORWARDER_ALLOW_IPS=*
```

Add this to the `airflow-cfg-overrides` Secret alongside the other `AIRFLOW__WEBSERVER__*` vars (see Section 9.3).

> **No WSGI middleware needed.** `AUTH_REMOTE_USER_ENV_VAR` is still required — FAB's view layer reads the username from the WSGI environ using that key before passing it into `auth_user_remote_user`. However once inside the override, `get_remote_user_info` reads all other identity data directly from `request.headers`, so no middleware is needed for roles, email, or name.

### 5.4 Istio with oauth2-proxy

Rather than using an NGINX ingress annotation, with Istio the oauth2-proxy runs as a standalone Deployment in the mesh. Traffic flow is:

```text
Browser
  │
  ▼
Istio IngressGateway  (TLS termination)
  │
  ├─ /oauth2/*  ──────────────────────────► oauth2-proxy Service
  │                                              │
  │                                    (redirects to Azure, sets cookie)
  │                                              │
  └─ /*  ──► EnvoyFilter (ext_authz) ───────────┘
               │  calls oauth2-proxy /oauth2/auth
               │  to validate cookie on every request
               │
               ▼  (on 200: forwards with injected headers)
          Airflow Webserver
```

The key Istio components are:

- **Gateway** — terminates TLS at the ingress
- **VirtualService** — routes `/oauth2/*` to the proxy and `/*` to Airflow
- **EnvoyFilter** — intercepts every inbound request to the Airflow pod and calls oauth2-proxy's `/oauth2/auth` endpoint via ext_authz before allowing it through
- **EnvoyFilter (header strip)** — removes `X-Auth-Request-*` headers from the downstream client before ext_authz adds them back, preventing spoofing

#### oauth2-proxy Deployment and Service

oauth2-proxy needs to be reachable both for the browser redirect flow (`/oauth2/start`, `/oauth2/callback`) and for Envoy's ext_authz check (`/oauth2/auth`). A single Service covers both:

```yaml
# oauth2-proxy-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: oauth2-proxy
  namespace: airflow
spec:
  replicas: 2
  selector:
    matchLabels:
      app: oauth2-proxy
  template:
    metadata:
      labels:
        app: oauth2-proxy
    spec:
      containers:
      - name: oauth2-proxy
        image: quay.io/oauth2-proxy/oauth2-proxy:v7.6.0
        args:
        - --config=/etc/oauth2-proxy/oauth2-proxy.cfg
        ports:
        - containerPort: 4180
        volumeMounts:
        - name: config
          mountPath: /etc/oauth2-proxy
        envFrom:
        - secretRef:
            name: oauth2-proxy-secrets
      volumes:
      - name: config
        configMap:
          name: oauth2-proxy-config
---
apiVersion: v1
kind: Service
metadata:
  name: oauth2-proxy
  namespace: airflow
spec:
  selector:
    app: oauth2-proxy
  ports:
  - name: http
    port: 4180
    targetPort: 4180
```

The oauth2-proxy config (`oauth2-proxy.cfg`) should set `upstreams = ["static://200"]` — in this Istio pattern the proxy is only responsible for auth, not for proxying upstream traffic. Airflow is reached directly via the VirtualService.

```ini
# oauth2-proxy.cfg (Istio mode — proxy does auth only, not upstream forwarding)
provider = "oidc"
oidc_issuer_url = "https://login.microsoftonline.com/<AZURE_TENANT_ID>/v2.0"
client_id = "<AZURE_APPLICATION_ID>"
client_secret = "<AZURE_SECRET>"

redirect_url = "https://airflow.example.com/oauth2/callback"

## Standard OIDC scopes — roles come from App Role assignments automatically
scope = "openid email profile"
oidc_extra_audiences = ["api://airflow-platform", "<AZURE_APPLICATION_ID>"]

# Static upstream — oauth2-proxy returns 200 on successful auth check
# rather than forwarding traffic itself. Istio handles the actual routing.
upstreams = ["static://200"]

set_xauthrequest = true
pass_access_token = true
pass_user_headers = true

cookie_name = "_oauth2_proxy"
cookie_secure = true
cookie_httponly = true
cookie_samesite = "lax"
cookie_expire = "8h"
cookie_refresh = "1h"
cookie_secret = "<32-byte-random-base64>"

email_domains = ["example.com"]
skip_auth_routes = ["^/health$"]

# Required: allow the /oauth2/auth endpoint to be called without a valid session
# (it's the endpoint Envoy calls to check auth — it must not redirect)
skip_provider_button = true
```

#### Gateway and VirtualService

```yaml
# gateway.yaml
apiVersion: networking.istio.io/v1beta1
kind: Gateway
metadata:
  name: airflow-gateway
  namespace: airflow
spec:
  selector:
    istio: ingressgateway
  servers:
  - port:
      number: 443
      name: https
      protocol: HTTPS
    tls:
      mode: SIMPLE
      credentialName: airflow-tls-cert   # references a TLS Secret
    hosts:
    - airflow.example.com
---
# virtualservice.yaml
apiVersion: networking.istio.io/v1beta1
kind: VirtualService
metadata:
  name: airflow
  namespace: airflow
spec:
  hosts:
  - airflow.example.com
  gateways:
  - airflow-gateway
  http:
  # Route the OAuth2 callback and redirect paths to oauth2-proxy
  - match:
    - uri:
        prefix: /oauth2
    route:
    - destination:
        host: oauth2-proxy
        port:
          number: 4180

  # All other traffic goes to Airflow webserver
  - route:
    - destination:
        host: airflow-webserver
        port:
          number: 8080
```

#### EnvoyFilter: Strip Incoming Auth Headers

This filter runs first and removes any `X-Auth-Request-*` headers the client may have sent, preventing identity spoofing before ext_authz adds the real ones:

```yaml
# envoyfilter-strip-headers.yaml
apiVersion: networking.istio.io/v1alpha3
kind: EnvoyFilter
metadata:
  name: airflow-strip-auth-headers
  namespace: airflow
spec:
  workloadSelector:
    labels:
      component: webserver    # target only the Airflow webserver pods
  configPatches:
  - applyTo: HTTP_FILTER
    match:
      context: SIDECAR_INBOUND
      listener:
        filterChain:
          filter:
            name: envoy.filters.network.http_connection_manager
            subFilter:
              name: envoy.filters.http.router
    patch:
      operation: INSERT_BEFORE
      value:
        name: envoy.filters.http.lua
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.http.lua.v3.LuaPerRoute
          inline_code: |
            function envoy_on_request(request_handle)
              -- Strip headers that oauth2-proxy will re-inject after auth check.
              -- Without this a downstream client could spoof their identity.
              request_handle:headers():remove("x-auth-request-user")
              request_handle:headers():remove("x-auth-request-email")
              request_handle:headers():remove("x-auth-request-roles")
            end
```

#### EnvoyFilter: ext_authz to oauth2-proxy

This filter is the core of the Istio auth integration. On every inbound request to the Airflow webserver, Envoy makes a sub-request to oauth2-proxy's `/oauth2/auth` endpoint. If oauth2-proxy returns 200 (valid session cookie), Envoy forwards the request to Airflow with the injected identity headers. If it returns 401/302 (no session or expired), Envoy returns the redirect response to the browser to start the OAuth2 flow.

```yaml
# envoyfilter-ext-authz.yaml
apiVersion: networking.istio.io/v1alpha3
kind: EnvoyFilter
metadata:
  name: airflow-ext-authz
  namespace: airflow
spec:
  workloadSelector:
    labels:
      component: webserver    # target only the Airflow webserver pods
  configPatches:
  - applyTo: HTTP_FILTER
    match:
      context: SIDECAR_INBOUND
      listener:
        filterChain:
          filter:
            name: envoy.filters.network.http_connection_manager
            subFilter:
              name: envoy.filters.http.router
    patch:
      operation: INSERT_BEFORE
      value:
        name: envoy.filters.http.ext_authz
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.http.ext_authz.v3.ExtAuthz
          # Use HTTP (not gRPC) because oauth2-proxy exposes a plain HTTP check endpoint
          http_service:
            server_uri:
              uri: http://oauth2-proxy.airflow.svc.cluster.local:4180
              cluster: outbound|4180||oauth2-proxy.airflow.svc.cluster.local
              timeout: 5s
            path_prefix: /oauth2/auth
            authorization_request:
              # Forward the original request headers to oauth2-proxy so it can
              # read the session cookie and the original Host for redirect URLs
              allowed_headers:
                patterns:
                - exact: cookie
                - exact: x-forwarded-host
                - exact: x-forwarded-proto
                - exact: x-forwarded-uri
            authorization_response:
              # Headers oauth2-proxy sets on a successful auth check that we
              # want forwarded to Airflow
              allowed_upstream_headers:
                patterns:
                - exact: x-auth-request-user
                - exact: x-auth-request-email
                - exact: x-auth-request-roles
              # Headers to forward back to the browser on a failed auth check
              # (e.g., the Location header on a 302 redirect to Azure login)
              allowed_client_headers_on_denied:
                patterns:
                - exact: location
                - exact: set-cookie
          # Return the upstream's full response on denial (preserves the 302 redirect)
          failure_mode_allow: false
          status_on_error:
            code: 503
```

> **Filter ordering:** The strip-headers Lua filter must be applied before the ext_authz filter. Both use `INSERT_BEFORE` relative to `envoy.filters.http.router`, so the last one inserted ends up first in the chain. Apply `airflow-strip-auth-headers` after `airflow-ext-authz` to ensure strip runs first, or use explicit `INSERT_FIRST` on the strip filter.
> **`failure_mode_allow: false`** means that if oauth2-proxy is unreachable, Envoy will return a 503 rather than allowing the request through unauthenticated. Set to `true` only during initial rollout if you need a fallback window.
> **Security note:** Because the strip-headers filter removes `X-Auth-Request-*` before ext_authz runs, the only source of those headers reaching Airflow is oauth2-proxy's authorization response. A client cannot inject them from outside the cluster.

---

## 6. Group-to-Role Mapping {#group-to-role-mapping}

There are two distinct approaches: mapping via **App Roles** (recommended) and mapping via raw **group Object IDs**.

### 6.1 Approach A: App Roles (Recommended)

This is the cleanest approach. You define App Roles on the App Registration (Section 2.2), assign them directly to users or Azure AD groups via the Enterprise Application blade (Section 2.4), and Azure includes the effective roles in the token's `roles` claim. The user's group membership is resolved by Azure — Airflow never needs to know about groups at all.

FAB's built-in Azure handler already populates `role_keys` from the `roles` claim (see Section 4.2), so no custom security manager is needed. You only need `AUTH_ROLES_MAPPING` to translate App Role values to Airflow role names:

```python
# In webserver_config.py — no custom security manager required
AUTH_ROLES_MAPPING = {
    "Airflow.Admin":  ["Admin"],
    "Airflow.Op":     ["Op"],
    "Airflow.User":   ["User"],
    "Airflow.Viewer": ["Viewer"],
    "Airflow.Public": ["Public"],
}

AUTH_ROLES_SYNC_AT_LOGIN = True
```

FAB reads `role_keys` from the dict returned by its built-in `get_oauth_user_info`, looks each value up in `AUTH_ROLES_MAPPING`, and assigns the resulting Airflow roles. Because Azure resolves group membership to App Roles before issuing the token, a user in `sg-airflow-admins` (which has `Airflow.Admin` assigned) will have `"Airflow.Admin"` in their `roles` claim with no further work on the Airflow side.

### 6.2 Approach B: Raw Group Object IDs

When you cannot use App Roles (e.g., the App Registration is shared with other systems), you can map Azure AD group Object IDs directly. This requires a custom security manager because FAB's default mapping only handles `roles` claims.

```python
import os
# Extend AzureSecurityManager (Section 4.2) so we inherit the overridden
# _decode_and_validate_azure_jwt with audience validation.
from webserver_config import AzureSecurityManager

class GroupMappingSecurityManager(AzureSecurityManager):
    """
    Map Azure AD group Object IDs to Airflow FAB roles.
    Groups arrive in the token as a list of UUIDs under the 'groups' claim.
    Extends AzureSecurityManager to inherit audience validation.
    """

    # Populated from env vars at startup
    GROUP_ROLE_MAP = {
        os.environ.get("AAD_GROUP_ID_ADMIN", "UNSET"):   ["Admin"],
        os.environ.get("AAD_GROUP_ID_OP", "UNSET"):      ["Op"],
        os.environ.get("AAD_GROUP_ID_USER", "UNSET"):    ["User"],
        os.environ.get("AAD_GROUP_ID_VIEWER", "UNSET"):  ["Viewer"],
    }

    def get_oauth_user_info(self, provider, response):
        # Call super() first — FAB's built-in Azure handler decodes and validates
        # the JWT internally. We only add group-based role resolution on top.
        info = super().get_oauth_user_info(provider, response)
        if provider == "azure":
            # Reuse our overridden _decode_and_validate_azure_jwt to extract
            # the groups claim — consistent with the rest of the auth flow
            # and avoids a separate jwt.decode call.
            id_token_raw = response.get("id_token", "")
            id_token = self._decode_and_validate_azure_jwt(id_token_raw)
            group_ids = id_token.get("groups", [])

            # Resolve group IDs to Airflow role names
            role_keys = list(info.get("role_keys", []))
            for gid in group_ids:
                role_keys.extend(self.GROUP_ROLE_MAP.get(gid, []))

            info["role_keys"] = list(set(role_keys))
        return info


CUSTOM_SECURITY_MANAGER = GroupMappingSecurityManager

# The AUTH_ROLES_MAPPING now maps Airflow role names to themselves
# because get_oauth_user_info already resolved them.
AUTH_ROLES_MAPPING = {
    "Admin":  ["Admin"],
    "Op":     ["Op"],
    "User":   ["User"],
    "Viewer": ["Viewer"],
}
```

### 6.3 Handling Groups Claim Overage

Azure will not include the `groups` claim in the token if a user belongs to more than approximately 200 groups. Instead, Azure sets `_claim_names: { groups: "src1" }` and `_claim_sources` with a Graph API endpoint. For reliable large-tenant behavior, always use App Roles rather than raw groups.

If you must use group-based mapping in large tenants, query the Graph API in your custom security manager:

```python
import requests

def get_user_groups(self, access_token: str, user_oid: str) -> list:
    """
    Fetch group memberships from Graph when the token groups claim is absent
    (overage scenario: _claim_names contains 'groups').
    """
    url = f"https://graph.microsoft.com/v1.0/users/{user_oid}/memberOf"
    headers = {"Authorization": f"Bearer {access_token}"}
    resp = requests.get(url, headers=headers, timeout=10)
    resp.raise_for_status()
    return [g["id"] for g in resp.json().get("value", [])]
```

This requires granting the App Registration the `GroupMember.Read.All` Graph permission (application permission, not delegated).

---

## 7. API Authentication: Users and SPNs {#api-authentication}

### 7.1 Airflow 2.10 API Authentication

Airflow 2.10's REST API supports authentication backends configured in `airflow.cfg`:

```ini
[api]
auth_backends = plugins.custom_jwt_auth
```

`get_api_user_info` handles token decoding and returns the normalised user dict via the overridden `_decode_and_validate_azure_jwt` (audience validation, signature verification). `auth_user_oauth` then handles user lookup, auto-provisioning, and role sync via `AUTH_ROLES_MAPPING` in one call — consistent with both the UI login flow and the oauth2-proxy mode:

```python
# custom_jwt_auth.py — placed on PYTHONPATH, e.g., /opt/airflow/plugins/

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
```

### 7.2 Airflow 3.x API Authentication

Airflow 3.x ships with a proper JWT-aware API auth stack. The `FabAuthManager` in the providers-fab package handles Bearer tokens natively when configured correctly. In `airflow.cfg`:

```ini
[core]
auth_manager = airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager

[api]
# 3.x uses auth_manager's get_api_auth for the API layer automatically
# No separate auth_backends needed when using FabAuthManager + JWT
```

The 3.x `FabAuthManager` exposes `get_authorized_jwt_identity()` which validates the token against the same JWKS endpoint used for UI login. You still need to set the audience and issuer in `webserver_config.py` as shown in Section 4.

### 7.3 Calling the API as a User (Bearer Token)

`azure-identity` provides `InteractiveBrowserCredential` for human users and `DeviceCodeCredential` for headless/CLI flows. Both handle token caching and refresh automatically:

```python
# get_user_token.py
import os
import requests
from azure.identity import InteractiveBrowserCredential, DeviceCodeCredential

AIRFLOW_BASE_URL = os.environ["AIRFLOW_BASE_URL"]
AUDIENCE         = os.environ["AIRFLOW_AZURE_AUDIENCE"]

def get_credential_interactive():
    """
    Opens a browser for interactive login — suitable for developer tooling.
    """
    return InteractiveBrowserCredential(
        client_id=os.environ["AZURE_APPLICATION_ID"],
        tenant_id=os.environ["AZURE_TENANT_ID"],
    )

def get_credential_device_code():
    """
    Prints a device code for headless/CLI environments.
    """
    return DeviceCodeCredential(
        client_id=os.environ["AZURE_APPLICATION_ID"],
        tenant_id=os.environ["AZURE_TENANT_ID"],
    )

def get_token(credential) -> str:
    # /.default scope returns all permissions the user has consented to.
    # azure-identity handles caching and silent refresh automatically.
    token = credential.get_token(f"{AUDIENCE}/.default")
    return token.token

def call_airflow_api(credential, endpoint: str) -> dict:
    token = get_token(credential)
    resp = requests.get(
        f"{AIRFLOW_BASE_URL}/api/v1/{endpoint}",
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()
```

### 7.4 Calling the API as an SPN (Client Credentials)

`ClientSecretCredential` handles the client credentials flow. Token caching and refresh are built in — no manual cache management needed:

```python
# spn_api_client.py
import os
import requests
from azure.identity import ClientSecretCredential

AIRFLOW_BASE_URL = os.environ["AIRFLOW_BASE_URL"]
AUDIENCE         = os.environ["AIRFLOW_AZURE_AUDIENCE"]

# Instantiate once — azure-identity caches the token and refreshes it
# automatically before expiry. Safe to reuse across requests.
_credential = ClientSecretCredential(
    tenant_id=os.environ["AZURE_TENANT_ID"],
    client_id=os.environ["SPN_CLIENT_ID"],
    client_secret=os.environ["SPN_CLIENT_SECRET"],
)

def get_spn_token() -> str:
    # IMPORTANT: scope must be <resource_uri>/.default for client credentials.
    # This tells Azure to include all App Role assignments in the token.
    token = _credential.get_token(f"{AUDIENCE}/.default")
    return token.token


def trigger_dag(dag_id: str, conf: dict | None = None) -> dict:
    resp = requests.post(
        f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns",
        headers={
            "Authorization": f"Bearer {get_spn_token()}",
            "Content-Type": "application/json",
        },
        json={"conf": conf or {}},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def list_dags() -> list:
    resp = requests.get(
        f"{AIRFLOW_BASE_URL}/api/v1/dags",
        headers={"Authorization": f"Bearer {get_spn_token()}"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json().get("dags", [])
```

> **Token caching:** `azure-identity` credentials cache tokens in memory and refresh them silently before expiry. For workloads running across multiple processes or pods, use `azure.identity.TokenCachePersistenceOptions` with a shared persistent cache, or instantiate the credential once per process and reuse it.

---

## 8. Session Configuration and Expiry {#session-configuration}

FAB uses Flask's server-side session. The session lifetime and cookie security settings are critical in a production environment.

### 8.1 Token Refresh vs Session Expiry

The session lifetime and the OAuth token lifetime are independent:

| Setting | Controls |
| --- | --- |
| `AIRFLOW__WEBSERVER__SESSION_LIFETIME_DAYS` | How long the Airflow UI session cookie is valid |
| `cookie_expire` in oauth2-proxy | How long the oauth2-proxy session is valid |
| `cookie_refresh` in oauth2-proxy | How often oauth2-proxy silently refreshes the token |
| Azure token lifetime policy | How long Azure access/refresh tokens are valid |

In a typical setup:

- Airflow session: 8 hours (configurable)
- oauth2-proxy cookie: 8 hours, refresh every 1 hour
- Azure access token: 1 hour (default, not easily changed for most tenants)
- Azure refresh token: 24 hours or longer (used by oauth2-proxy transparently)

When the Airflow session expires, the user is redirected to `/login`, which triggers oauth2-proxy's silent refresh if the refresh token is still valid. The user only sees a login prompt if both the session AND the refresh token have expired.

### 8.2 Configuring Azure Token Lifetime (Optional)

For tenants where you control the policy, you can extend access token lifetimes using Azure AD token lifetime policies:

```bash
# Create a token lifetime policy (60-minute access token, 14-day refresh)
az rest --method POST \
  --uri "https://graph.microsoft.com/v1.0/policies/tokenLifetimePolicies" \
  --body '{
    "definition": [
      "{\"TokenLifetimePolicy\":{\"Version\":1,\"AccessTokenLifetime\":\"01:00:00\",\"MaxInactiveTime\":\"14.00:00:00\"}}"
    ],
    "displayName": "AirflowTokenPolicy",
    "isOrganizationDefault": false
  }'

# Assign the policy to your App Registration
az rest --method POST \
  --uri "https://graph.microsoft.com/v1.0/applications/<APP_OBJECT_ID>/tokenLifetimePolicies/\$ref" \
  --body '{"@odata.id": "https://graph.microsoft.com/v1.0/policies/tokenLifetimePolicies/<POLICY_ID>"}'
```

---

## 9. Environment Variable–Driven Configuration {#environment-variables}

Airflow's `AIRFLOW__SECTION__KEY` environment variable pattern maps directly to `airflow.cfg` settings and takes precedence over values in `airflow.cfg`. This is the preferred way to configure anything that has a corresponding `airflow.cfg` key — it keeps `webserver_config.py` lean and makes the deployment fully declarative.

The rule of thumb is:

- **`AIRFLOW__*` env vars** — anything that has an `airflow.cfg` equivalent: secret key, session lifetime, cookie settings, auth manager, RBAC, webserver config file path, etc.
- **`webserver_config.py`** — only things that have no `airflow.cfg` equivalent and must be expressed in Python: `OAUTH_PROVIDERS`, `AUTH_ROLES_MAPPING`, `CUSTOM_SECURITY_MANAGER`.

### 9.1 Airflow Config via `AIRFLOW__` Environment Variables

The following covers all the auth-relevant `airflow.cfg` settings expressed as env vars:

```bash
# ─── Core ─────────────────────────────────────────────────────────────────────

# Airflow 3.x only: select FAB as the auth manager
AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager

# ─── Webserver ────────────────────────────────────────────────────────────────

# Flask session secret key — must be consistent across all webserver replicas
AIRFLOW__WEBSERVER__SECRET_KEY=<random-secret>

# Enable Flask-AppBuilder RBAC UI (required for FAB auth)
AIRFLOW__WEBSERVER__RBAC=True

# Path to webserver_config.py
AIRFLOW__WEBSERVER__CONFIG_FILE=/opt/airflow/webserver_config.py

# Session cookie lifetime in seconds (8 hours = 28800)
AIRFLOW__WEBSERVER__WEB_SERVER_SSL_CERT=
AIRFLOW__WEBSERVER__SESSION_BACKEND=securecookie

# ─── FAB (Airflow 2.10.4+ with providers-fab) ─────────────────────────────────

# How often FAB syncs permissions to the DB (seconds)
AIRFLOW__FAB__UPDATE_FAB_PERMS=True
AIRFLOW__FAB__AUTH_RATE_LIMITED=True
AIRFLOW__FAB__AUTH_RATE_LIMIT=5 per 1 minute
```

### 9.2 Complete Environment Variable Reference

Two categories: `AIRFLOW__` vars that feed directly into `airflow.cfg`, and application-level vars read by `webserver_config.py` via `os.environ`.

**`AIRFLOW__` vars (airflow.cfg overrides):**

| Variable | airflow.cfg equivalent | Description |
| --- | --- | --- |
| `AIRFLOW__CORE__AUTH_MANAGER` | `[core] auth_manager` | FAB auth manager class (3.x only) |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | `[webserver] secret_key` | Flask session secret key |
| `AIRFLOW__WEBSERVER__RBAC` | `[webserver] rbac` | Enable FAB RBAC UI |
| `AIRFLOW__WEBSERVER__CONFIG_FILE` | `[webserver] config_file` | Path to webserver_config.py |
| `AIRFLOW__WEBSERVER__SESSION_LIFETIME_DAYS` | `[webserver] session_lifetime_days` | Session lifetime in days |
| `AIRFLOW__WEBSERVER__COOKIE_SECURE` | `[webserver] cookie_secure` | HTTPS-only session cookie |
| `AIRFLOW__WEBSERVER__COOKIE_SAMESITE` | `[webserver] cookie_samesite` | SameSite cookie policy (`Lax` or `Strict`) |
| `AIRFLOW__WEBSERVER__FORWARDER_ALLOW_IPS` | `[webserver] forwarder_allow_ips` | IPs Gunicorn trusts for forwarded headers (use `*` inside Istio mesh) |
| `AIRFLOW__FAB__UPDATE_FAB_PERMS` | `[fab] update_fab_perms` | Sync FAB perms on startup |
| `AIRFLOW__FAB__AUTH_RATE_LIMITED` | `[fab] auth_rate_limited` | Enable login rate limiting |
| `AIRFLOW__FAB__AUTH_RATE_LIMIT` | `[fab] auth_rate_limit` | Rate limit expression |
| `AIRFLOW__API__AUTH_BACKENDS` | `[api] auth_backends` | API auth backend(s) |

**Application-level vars (read by `webserver_config.py` via `os.environ`):**

| Variable | Description |
| --- | --- |
| `AZURE_TENANT_ID` | Azure AD tenant ID |
| `AZURE_APPLICATION_ID` | App Registration client ID |
| `AZURE_SECRET` | App Registration client secret |
| `AIRFLOW_AZURE_AUDIENCE` | Resource server URI (`api://airflow-platform`) |
| `AIRFLOW_BASE_URL` | Base URL for API clients (e.g. `https://airflow.example.com`) |
| `AAD_GROUP_ID_ADMIN` | Object ID of the admin Azure AD group |
| `AAD_GROUP_ID_OP` | Object ID of the op Azure AD group |
| `AAD_GROUP_ID_USER` | Object ID of the user Azure AD group |
| `AAD_GROUP_ID_VIEWER` | Object ID of the viewer Azure AD group |
| `SPN_CLIENT_ID` | SPN application client ID (API clients) |
| `SPN_CLIENT_SECRET` | SPN client secret (API clients) |

### 9.3 Kubernetes Secrets + EnvFrom Pattern

Split into two Secrets: one for `AIRFLOW__` config vars (non-sensitive settings can also go in a ConfigMap), one for application-level secrets read by `webserver_config.py`:

```yaml
# secret-airflow-config.yaml
# AIRFLOW__ vars — these override airflow.cfg directly
apiVersion: v1
kind: Secret
metadata:
  name: airflow-cfg-overrides
  namespace: airflow
type: Opaque
stringData:
  AIRFLOW__WEBSERVER__SECRET_KEY:              "<random-secret>"
  AIRFLOW__WEBSERVER__RBAC:                    "True"
  AIRFLOW__WEBSERVER__CONFIG_FILE:             "/opt/airflow/webserver_config.py"
  AIRFLOW__WEBSERVER__SESSION_LIFETIME_DAYS:   "1"
  AIRFLOW__WEBSERVER__COOKIE_SECURE:           "True"
  AIRFLOW__WEBSERVER__COOKIE_SAMESITE:         "Lax"
  AIRFLOW__WEBSERVER__FORWARDER_ALLOW_IPS:     "*"
  AIRFLOW__FAB__UPDATE_FAB_PERMS:              "True"
  AIRFLOW__FAB__AUTH_RATE_LIMITED:  "True"
  AIRFLOW__FAB__AUTH_RATE_LIMIT:    "5 per 1 minute"
  AIRFLOW__API__AUTH_BACKENDS:      "airflow.providers.fab.auth_manager.api.auth.backend.basic_auth,airflow.providers.fab.auth_manager.api.auth.backend.session"
  # 3.x only:
  AIRFLOW__CORE__AUTH_MANAGER:      "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
---
# secret-airflow-azure.yaml
# Application-level vars — read by webserver_config.py via os.environ
apiVersion: v1
kind: Secret
metadata:
  name: airflow-azure-auth
  namespace: airflow
type: Opaque
stringData:
  AZURE_TENANT_ID:                "<AZURE_TENANT_ID>"
  AZURE_APPLICATION_ID:           "<AZURE_APPLICATION_ID>"
  AZURE_SECRET:                   "<SECRET>"
  AIRFLOW_AZURE_AUDIENCE:         "api://airflow-platform"
  AAD_GROUP_ID_ADMIN:             "<GROUP_OBJ_ID>"
  AAD_GROUP_ID_OP:                "<GROUP_OBJ_ID>"
  AAD_GROUP_ID_USER:              "<GROUP_OBJ_ID>"
  AAD_GROUP_ID_VIEWER:            "<GROUP_OBJ_ID>"
```

```yaml
# airflow-webserver deployment snippet
spec:
  containers:
  - name: airflow-webserver
    image: apache/airflow:2.10.x
    envFrom:
    - secretRef:
        name: airflow-cfg-overrides   # AIRFLOW__ vars applied first
    - secretRef:
        name: airflow-azure-auth      # os.environ vars for webserver_config.py
```

### 9.4 `webserver_config.py` — Production-Ready Minimal Template

With `AIRFLOW__` vars handling all `airflow.cfg`-equivalent settings, `webserver_config.py` only needs to contain what cannot be expressed as an `airflow.cfg` key — the OAuth provider definition, role mapping, and session lifetime:

```python
# webserver_config.py — production minimal template
# Only contains config with no airflow.cfg equivalent.
# Secret key, RBAC, auth manager, session, and cookie settings
# are all handled via AIRFLOW__WEBSERVER__* env vars — see Section 9.

import os
from flask_appbuilder.security.manager import AUTH_OAUTH

# ─── Auth type ────────────────────────────────────────────────────────────────
AUTH_TYPE                   = AUTH_OAUTH
AUTH_USER_REGISTRATION      = True
AUTH_USER_REGISTRATION_ROLE = "Public"
AUTH_ROLES_SYNC_AT_LOGIN    = True

# Read Azure identity values from env — injected via Kubernetes Secret
TENANT_ID = os.environ["AZURE_TENANT_ID"]
CLIENT_ID = os.environ["AZURE_APPLICATION_ID"]
SECRET    = os.environ["AZURE_SECRET"]

# ─── OAuth provider ───────────────────────────────────────────────────────────
OAUTH_PROVIDERS = [{
    "name": "azure",
    "icon": "fa-windows",
    "token_key": "access_token",
    "remote_app": {
        "client_id":         CLIENT_ID,
        "client_secret":     SECRET,
        "api_base_url":      f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0",
        "request_token_url": None,
        "access_token_url":  f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token",
        "authorize_url":     f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/authorize",
        "client_kwargs": {
            "scope": "email profile openid",
            # "resource": os.environ["AIRFLOW_AZURE_AUDIENCE"],  # enable for aud validation
            # "verify_signature": True,  # defaults to False — enable in production
        },
    },
}]

# ─── Role mapping ─────────────────────────────────────────────────────────────
AUTH_ROLES_MAPPING = {
    "Airflow.Admin":  ["Admin"],
    "Airflow.Op":     ["Op"],
    "Airflow.User":   ["User"],
    "Airflow.Viewer": ["Viewer"],
    "Airflow.Public": ["Public"],
}

# Session, cookie, and secret key settings are all handled via
# AIRFLOW__WEBSERVER__* env vars — nothing to set here.
```

---

## 10. Key Differences Between 2.10 and 3.x {#version-differences}

| Area | Airflow 2.10 | Airflow 3.x |
| --- | --- | --- |
| Auth manager config | Implicit (FAB is the only option) | `[core] auth_manager` must be set explicitly |
| FAB package | Bundled with `apache-airflow` | Separate `apache-airflow-providers-fab` package |
| Security manager base class | `AirflowSecurityManagerOverride` (providers-fab, available 2.10.4+) | Same — no change |
| API auth backends | `airflow.cfg [api] auth_backends` | Handled by `FabAuthManager` natively |
| `webserver_config.py` location | `[webserver] config_file` | Same |
| JWT audience validation | Manual (via custom backend) | Native in providers-fab |
| `AUTH_ROLES_SYNC_AT_LOGIN` | Supported | Supported |
| SPN auto-provisioning | Manual (custom backend required) | Improved via `FabAuthManager` hooks |

### Airflow 3.x `airflow.cfg` Minimal Auth Additions

```ini
[core]
auth_manager = airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager

[fab]
# Update interval for role/permission sync (seconds). Default: 1800
update_fab_perms = true
```

---

## 11. Troubleshooting Checklist {#troubleshooting}

**Login redirects but returns to login page immediately**

- Check that `AIRFLOW__WEBSERVER__SECRET_KEY` is the same across all webserver replicas. Mismatched secret keys invalidate the session on the second request.
- Verify the redirect URI registered in Azure exactly matches the Airflow URL (trailing slash matters).

**`roles` claim is empty in the token**

- Confirm the group has the App Role assigned in the **Enterprise Application** blade, not the App Registration blade.
- Check that `AUTH_ROLES_SYNC_AT_LOGIN = True` is set.
- Decode the raw JWT (jwt.io) and inspect the `roles` claim directly.

**SPN gets a 401 when calling the API**

- Confirm the SPN used `/.default` scope, not a named scope: `api://airflow-platform/.default`
- Check that the `aud` claim in the decoded token matches `AUDIENCE` in the custom JWT auth backend
- Confirm the App Role was assigned directly to the SPN — SPNs are not group members and do not inherit group-based role assignments
- SPNs authenticate via the API only using client credentials; attempting to log in via the UI will fail by design

**Session expiry is too short / too long**

- Set `AIRFLOW__WEBSERVER__SESSION_LIFETIME_DAYS` env var — this is the correct way to control session lifetime, not `PERMANENT_SESSION_LIFETIME` in `webserver_config.py`.
- Note that Azure access token expiry (typically 1 hour) is separate from Airflow session expiry.

**`AUTH_ROLES_MAPPING` not applying on login**

- Ensure `AUTH_ROLES_SYNC_AT_LOGIN = True`.
- Check that `role_keys` in the dict returned by `get_oauth_user_info` contains the exact strings used as keys in `AUTH_ROLES_MAPPING`.
- Add logging to your security manager override to inspect what `role_keys` are returned.

---

*Last updated: 2025. Tested against Airflow 2.10.x and Airflow 3.0.x with apache-airflow-providers-fab 1.x. Azure AD / Entra ID tenant configuration may vary — consult the Entra ID documentation for current App Role and token claim behavior.*
