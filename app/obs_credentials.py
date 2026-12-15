"""Retrieve the existing OBS contribution credentials; never rotate or persist them here."""
import os
from urllib.parse import urlencode, quote
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

SERVER = "rtmps://stream.bootneckhosting.com:1936"
PRIVATE_HEADERS = {"Cache-Control": "no-store, private", "Pragma": "no-cache", "Referrer-Policy": "no-referrer"}

def router(mutation):
    r = APIRouter()
    @r.post("/api/obs/credentials", dependencies=[Depends(mutation)])
    def reveal():
        user = os.getenv("INGEST_USER", "obs")
        password = os.getenv("INGEST_PASSWORD", "")
        if not user or not password or password == "replace-at-runtime":
            return JSONResponse({"detail": "OBS ingest credentials are not configured on the dashboard. Contact the server administrator."}, status_code=503, headers=PRIVATE_HEADERS)
        key = "live?" + urlencode({"user": user, "pass": password}, quote_via=quote)
        return JSONResponse({"server": SERVER, "key": key}, headers=PRIVATE_HEADERS)
    return r
