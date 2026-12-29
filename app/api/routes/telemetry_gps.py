
import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any, Awaitable, Callable

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api", tags=["telemetry-gps"])


class BindPhoneRequest(BaseModel):
    dId: str = Field(..., min_length=1)
    phone: str = Field(..., min_length=8)
    variable: str = Field(default="gps", min_length=1)
    templateId: str | None = None
    templateName: str | None = None


class GpsTelemetryRequest(BaseModel):
    dId: str = Field(..., min_length=1)
    phone: str | None = None
    lat: float = Field(..., ge=-90, le=90)
    lng: float = Field(..., ge=-180, le=180)
    heading: float = 0.0
    ts: int | None = None


def _hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _normalize_phone(phone: str) -> str:
    return "".join(ch for ch in phone if ch.isdigit() or ch == "+")


def _mask_token(token: str | None) -> str:
    if not token:
        return "none"
    t = token.strip()
    if len(t) <= 8:
        return "***"
    return f"{t[:4]}...{t[-4:]}"


def _extract_token(
    authorization: str | None,
    x_device_token: str | None,
) -> str:
    if x_device_token and x_device_token.strip():
        return x_device_token.strip()
    if authorization and authorization.lower().startswith("bearer "):
        return authorization[7:].strip()
    raise HTTPException(status_code=401, detail="Falta token de dispositivo")


async def publish_emqx_http(
    topic: str,
    payload: dict[str, Any],
    qos: int = 1,
    retain: bool = False,
) -> None:
    raw_host = (
        os.getenv("CLOUDFLARE_EMQX_TUNNEL_URL")
        or os.getenv("EMQX_API_HOST")
        or ""
    ).strip().rstrip("/")
    if not raw_host:
        raise RuntimeError("CLOUDFLARE_EMQX_TUNNEL_URL ni EMQX_API_HOST configurados")

    host = raw_host if raw_host.startswith(("http://", "https://")) else f"https://{raw_host}"
    base_url = f"{host}/api/v5"

    username = os.getenv("EMQX_DASHBOARD_USER", "admin")
    password = os.getenv("EMQX_DASHBOARD_PASSWORD", "virus123")

    cf_client_id = os.getenv("CF_ACCESS_CLIENT_ID", "").strip()
    cf_client_secret = os.getenv("CF_ACCESS_CLIENT_SECRET", "").strip()
    cf_headers = {}
    if cf_client_id and cf_client_secret:
        cf_headers = {
            "CF-Access-Client-Id": cf_client_id,
            "CF-Access-Client-Secret": cf_client_secret,
        }

    async with httpx.AsyncClient(verify=False, timeout=10.0) as client_http:
        login_res = await client_http.post(
            f"{base_url}/login",
            json={"username": username, "password": password},
            headers={"Content-Type": "application/json", **cf_headers},
        )
        login_res.raise_for_status()
        emqx_token = login_res.json().get("token") or login_res.json().get("access_token")
        if not emqx_token:
            raise RuntimeError("No se obtuvo token de EMQX API v5")

        publish_payload = {
            "topic": topic,
            "payload": json.dumps(payload),
            "qos": qos,
            "retain": retain,
        }
        headers = {
            "Authorization": f"Bearer {emqx_token}",
            "Content-Type": "application/json",
            **cf_headers,
        }
        pub_res = await client_http.post(
            f"{base_url}/publish",
            json=publish_payload,
            headers=headers,
        )
        print(f"📡 [EMQX-PUB] status={pub_res.status_code} topic={topic}", flush=True)
        pub_res.raise_for_status()


def get_db(request: Request):
    db = getattr(request.app.state, "database", None)
    if db is None:
        raise HTTPException(status_code=500, detail="Base de datos no inicializada")
    return db


def get_current_user_id(
    request: Request,
    token: str | None = Header(default=None, alias="token"),
) -> str:
    resolver = getattr(request.app.state, "get_user_email_from_token", None)
    if resolver is None:
        raise HTTPException(status_code=500, detail="Auth no inicializada")
    return resolver(token)


def get_mqtt_publisher() -> Callable[[str, dict[str, Any], int], Awaitable[None]]:
    async def _publisher(topic: str, payload: dict[str, Any], qos: int = 1) -> None:
        await publish_emqx_http(topic, payload, qos=qos, retain=False)

    return _publisher


@router.post("/device/bind-phone")
async def bind_phone(
    payload: BindPhoneRequest,
    user_id: str = Depends(get_current_user_id),
    db=Depends(get_db),
):
    device = await db.devices.find_one({"dId": payload.dId, "userId": user_id})
    if not device:
        raise HTTPException(status_code=404, detail="Device no encontrado para este usuario")

    clean_phone = _normalize_phone(payload.phone)
    raw_token = secrets.token_urlsafe(32)
    token_hash = _hash_token(raw_token)

    await db.devices.update_one(
        {"_id": device["_id"]},
        {
            "$set": {
                "phone": clean_phone,
                "gpsVariable": payload.variable,
                "gpsTemplateId": payload.templateId or device.get("templateId"),
                "gpsTemplateName": payload.templateName or device.get("templateName"),
                "gpsTokenHash": token_hash,
                "gpsTokenActive": True,
                "gpsBoundAt": int(time.time() * 1000),
            }
        },
    )

    topic = f"{user_id}/{payload.dId}/{payload.variable}/sdata"
    return {
        "status": "success",
        "dId": payload.dId,
        "topic": topic,
        "reportToken": raw_token,
        "message": "Celular vinculado",
    }


@router.post("/telemetry/gps")
async def ingest_gps(
    request: Request,
    payload: GpsTelemetryRequest,
    authorization: str | None = Header(default=None),
    x_device_token: str | None = Header(default=None),
    db=Depends(get_db),
    mqtt_publish=Depends(get_mqtt_publisher),
):
    raw_body = await request.body()
    raw_text = raw_body.decode("utf-8", errors="replace")
    auth_mode = (
        "x-device-token"
        if (x_device_token and x_device_token.strip())
        else ("bearer" if (authorization and authorization.lower().startswith("bearer ")) else "none")
    )
    token_preview = _mask_token(x_device_token or authorization)

    print(
        "📥 [CELU-GPS] "
        f"ip={request.client.host if request.client else '?'} "
        f"auth={auth_mode}({token_preview}) "
        f"content_type={request.headers.get('content-type', '?')} "
        f"bytes={len(raw_body)} "
        f"raw={raw_text[:2000]}",
        flush=True,
    )

    raw_token = _extract_token(authorization, x_device_token)

    device = await db.devices.find_one({"dId": payload.dId, "gpsTokenActive": True})
    expected_hash = device.get("gpsTokenHash") if device else None
    if not device or not expected_hash:
        raise HTTPException(status_code=401, detail="Dispositivo no vinculado o token inactivo")

    if not hmac.compare_digest(expected_hash, _hash_token(raw_token)):
        raise HTTPException(status_code=401, detail="Token de dispositivo inválido")

    if payload.phone and device.get("phone"):
        if _normalize_phone(payload.phone) != _normalize_phone(device["phone"]):
            raise HTTPException(status_code=403, detail="El teléfono no coincide con el device")

    user_id = device["userId"]
    variable_gps = device.get("gpsVariable") or "gps"
    topic = f"{user_id}/{payload.dId}/{variable_gps}/sdata"
    ts = payload.ts or int(time.time() * 1000)

    mqtt_payload = {
        "gps": {
            "lat": payload.lat,
            "lng": payload.lng,
            "heading": payload.heading,
        },
        "ts": ts,
    }

    print(f"📤 [GPS-MQTT] topic={topic} payload={json.dumps(mqtt_payload)}", flush=True)

    await db.devices.update_one(
        {"_id": device["_id"]},
        {
            "$set": {
                "lastGps": {
                    "lat": payload.lat,
                    "lng": payload.lng,
                    "heading": payload.heading,
                    "ts": ts,
                    "topic": topic,
                }
            }
        },
    )

    try:
        await mqtt_publish(topic, mqtt_payload, 1)
        mqtt_status = "published"
    except Exception as exc:
        mqtt_status = f"queued_offline: {type(exc).__name__}"
        print(f"❌ [GPS-MQTT-ERR] topic={topic} err={type(exc).__name__}: {exc}", flush=True)

    return {
        "status": "ok",
        "dId": payload.dId,
        "topic": topic,
        "mqtt": mqtt_status,
    }




# import hashlib
# import hmac
# import json
# import os
# import secrets
# import time
# from typing import Any, Awaitable, Callable

# import httpx
# from fastapi import APIRouter, Depends, Header, HTTPException, Request
# from pydantic import BaseModel, Field

# router = APIRouter(prefix="/api", tags=["telemetry-gps"])


# class BindPhoneRequest(BaseModel):
#     dId: str = Field(..., min_length=1)
#     phone: str = Field(..., min_length=8)
#     variable: str = Field(default="gps", min_length=1)
#     templateId: str | None = None
#     templateName: str | None = None


# class GpsTelemetryRequest(BaseModel):
#     dId: str = Field(..., min_length=1)
#     phone: str | None = None
#     lat: float = Field(..., ge=-90, le=90)
#     lng: float = Field(..., ge=-180, le=180)
#     heading: float = 0.0
#     ts: int | None = None


# def _hash_token(raw_token: str) -> str:
#     return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


# def _normalize_phone(phone: str) -> str:
#     return "".join(ch for ch in phone if ch.isdigit() or ch == "+")


# def _extract_token(
#     authorization: str | None,
#     x_device_token: str | None,
# ) -> str:
#     if x_device_token and x_device_token.strip():
#         return x_device_token.strip()
#     if authorization and authorization.lower().startswith("bearer "):
#         return authorization[7:].strip()
#     raise HTTPException(status_code=401, detail="Falta token de dispositivo")


# async def publish_emqx_http(
#     topic: str,
#     payload: dict[str, Any],
#     qos: int = 1,
#     retain: bool = False,
# ) -> None:
#     raw_host = (
#         os.getenv("CLOUDFLARE_EMQX_TUNNEL_URL")
#         or os.getenv("EMQX_API_HOST")
#         or ""
#     ).strip().rstrip("/")
#     if not raw_host:
#         raise RuntimeError("CLOUDFLARE_EMQX_TUNNEL_URL ni EMQX_API_HOST configurados")

#     host = raw_host if raw_host.startswith(("http://", "https://")) else f"https://{raw_host}"
#     base_url = f"{host}/api/v5"

#     username = os.getenv("EMQX_DASHBOARD_USER", "admin")
#     password = os.getenv("EMQX_DASHBOARD_PASSWORD", "virus123")

#     cf_client_id = os.getenv("CF_ACCESS_CLIENT_ID", "").strip()
#     cf_client_secret = os.getenv("CF_ACCESS_CLIENT_SECRET", "").strip()
#     cf_headers = {}
#     if cf_client_id and cf_client_secret:
#         cf_headers = {
#             "CF-Access-Client-Id": cf_client_id,
#             "CF-Access-Client-Secret": cf_client_secret,
#         }

#     async with httpx.AsyncClient(verify=False, timeout=10.0) as client_http:
#         login_res = await client_http.post(
#             f"{base_url}/login",
#             json={"username": username, "password": password},
#             headers={"Content-Type": "application/json", **cf_headers},
#         )
#         login_res.raise_for_status()
#         emqx_token = login_res.json().get("token") or login_res.json().get("access_token")
#         if not emqx_token:
#             raise RuntimeError("No se obtuvo token de EMQX API v5")

#         publish_payload = {
#             "topic": topic,
#             "payload": json.dumps(payload),
#             "qos": qos,
#             "retain": retain,
#         }
#         headers = {
#             "Authorization": f"Bearer {emqx_token}",
#             "Content-Type": "application/json",
#             **cf_headers,
#         }
#         pub_res = await client_http.post(
#             f"{base_url}/publish",
#             json=publish_payload,
#             headers=headers,
#         )
#         pub_res.raise_for_status()


# def get_db(request: Request):
#     db = getattr(request.app.state, "database", None)
#     if db is None:
#         raise HTTPException(status_code=500, detail="Base de datos no inicializada")
#     return db


# def get_current_user_id(
#     request: Request,
#     token: str | None = Header(default=None, alias="token"),
# ) -> str:
#     resolver = getattr(request.app.state, "get_user_email_from_token", None)
#     if resolver is None:
#         raise HTTPException(status_code=500, detail="Auth no inicializada")
#     return resolver(token)


# def get_mqtt_publisher() -> Callable[[str, dict[str, Any], int], Awaitable[None]]:
#     async def _publisher(topic: str, payload: dict[str, Any], qos: int = 1) -> None:
#         await publish_emqx_http(topic, payload, qos=qos, retain=False)

#     return _publisher


# @router.post("/device/bind-phone")
# async def bind_phone(
#     payload: BindPhoneRequest,
#     user_id: str = Depends(get_current_user_id),
#     db=Depends(get_db),
# ):
#     device = await db.devices.find_one({"dId": payload.dId, "userId": user_id})
#     if not device:
#         raise HTTPException(status_code=404, detail="Device no encontrado para este usuario")

#     clean_phone = _normalize_phone(payload.phone)
#     raw_token = secrets.token_urlsafe(32)
#     token_hash = _hash_token(raw_token)

#     await db.devices.update_one(
#         {"_id": device["_id"]},
#         {
#             "$set": {
#                 "phone": clean_phone,
#                 "gpsVariable": payload.variable,
#                 "gpsTemplateId": payload.templateId or device.get("templateId"),
#                 "gpsTemplateName": payload.templateName or device.get("templateName"),
#                 "gpsTokenHash": token_hash,
#                 "gpsTokenActive": True,
#                 "gpsBoundAt": int(time.time() * 1000),
#             }
#         },
#     )

#     topic = f"{user_id}/{payload.dId}/{payload.variable}/sdata"
#     return {
#         "status": "success",
#         "dId": payload.dId,
#         "topic": topic,
#         "reportToken": raw_token,
#         "message": "Celular vinculado",
#     }


# @router.post("/telemetry/gps")
# async def ingest_gps(
#     payload: GpsTelemetryRequest,
#     authorization: str | None = Header(default=None),
#     x_device_token: str | None = Header(default=None),
#     db=Depends(get_db),
#     mqtt_publish=Depends(get_mqtt_publisher),
# ):
#     raw_token = _extract_token(authorization, x_device_token)

#     device = await db.devices.find_one({"dId": payload.dId, "gpsTokenActive": True})
#     expected_hash = device.get("gpsTokenHash") if device else None
#     if not device or not expected_hash:
#         raise HTTPException(status_code=401, detail="Dispositivo no vinculado o token inactivo")

#     if not hmac.compare_digest(expected_hash, _hash_token(raw_token)):
#         raise HTTPException(status_code=401, detail="Token de dispositivo inválido")

#     if payload.phone and device.get("phone"):
#         if _normalize_phone(payload.phone) != _normalize_phone(device["phone"]):
#             raise HTTPException(status_code=403, detail="El teléfono no coincide con el device")

#     user_id = device["userId"]
#     variable_gps = device.get("gpsVariable") or "gps"
#     topic = f"{user_id}/{payload.dId}/{variable_gps}/sdata"
#     ts = payload.ts or int(time.time() * 1000)

#     mqtt_payload = {
#         "gps": {
#             "lat": payload.lat,
#             "lng": payload.lng,
#             "heading": payload.heading,
#         },
#         "ts": ts,
#     }

#     await db.devices.update_one(
#         {"_id": device["_id"]},
#         {
#             "$set": {
#                 "lastGps": {
#                     "lat": payload.lat,
#                     "lng": payload.lng,
#                     "heading": payload.heading,
#                     "ts": ts,
#                     "topic": topic,
#                 }
#             }
#         },
#     )

#     try:
#         await mqtt_publish(topic, mqtt_payload, 1)
#         mqtt_status = "published"
#     except Exception as exc:
#         mqtt_status = f"queued_offline: {type(exc).__name__}"

#     return {
#         "status": "ok",
#         "dId": payload.dId,
#         "topic": topic,
#         "mqtt": mqtt_status,
#     }