"""Single-administrator YouTube OAuth connection."""
import base64
import hashlib
import json
import os
import secrets
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse, HTMLResponse
from .connections import cipher
from . import accounts

CONFIG=Path("/run/secrets/youtube-oauth.json")
TOKEN=Path("/data/youtube-oauth.enc")
CALLBACK="https://stream.bootneckhosting.com/auth/youtube/callback"
SCOPE="https://www.googleapis.com/auth/youtube.force-ssl"
LOCK=threading.RLock()
pending={}

def config():
    try:
        return json.loads(CONFIG.read_text())["web"]
    except (OSError, ValueError, KeyError):
        raise HTTPException(503,"YouTube OAuth credentials unavailable")

def request_json(url, data=None, token=None):
    headers={"Accept":"application/json"}
    if token:
        headers["Authorization"]="Bearer "+token
    if data is not None:
        headers["Content-Type"]="application/x-www-form-urlencoded"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=urllib.parse.urlencode(data).encode() if data is not None else None, headers=headers), timeout=15) as response:
            return json.load(response)
    except (OSError, ValueError):
        raise HTTPException(502,"Google request failed; check account permissions or reconnect")

def exchange(data):
    c=config()
    return request_json("https://oauth2.googleapis.com/token", {**data,"client_id":c["client_id"],"client_secret":c["client_secret"]})

def save(data):
    selected=accounts.yt_context.get()
    if selected is not None:
        if accounts.identity('youtube',data)!=selected:raise HTTPException(409,'Account context mismatch')
        accounts.remember('youtube',data)
        return
    fd,name=tempfile.mkstemp(dir=TOKEN.parent)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(cipher().encrypt(json.dumps(data).encode()))
        os.replace(name,TOKEN)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def load():
    selected=accounts.yt_context.get()
    if selected is not None:return accounts.get('youtube',selected)['token']
    return json.loads(cipher().decrypt(TOKEN.read_bytes())) if TOKEN.exists() else {}

def access_token():
    with LOCK:
        data=load()
        if not data:
            raise HTTPException(409,"Connect YouTube first")
        if data.get("expires_at",0)>time.time()+60:
            return data["access_token"]
        if not data.get("refresh_token"):
            raise HTTPException(409,"Reconnect YouTube")
        updated=exchange({"grant_type":"refresh_token","refresh_token":data["refresh_token"]})
        data.update(updated,expires_at=time.time()+int(updated.get("expires_in",3600)))
        save(data)
        return data["access_token"]

def router(authenticate, mutation):
    r=APIRouter()
    @r.post("/api/youtube/connect",dependencies=[Depends(mutation)])
    def connect():
        c=config()
        state=secrets.token_urlsafe(32)
        verifier=secrets.token_urlsafe(64)
        challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
        with LOCK:
            pending.clear()
            pending[state]=(time.monotonic()+600,verifier)
        url="https://accounts.google.com/o/oauth2/v2/auth?"+urllib.parse.urlencode({"client_id":c["client_id"],"redirect_uri":CALLBACK,"response_type":"code","scope":SCOPE,"access_type":"offline","prompt":"consent select_account","state":state,"code_challenge":challenge,"code_challenge_method":"S256"})
        return {"url":url}
    @r.get("/auth/youtube/callback")
    async def callback(request:Request,user=Depends(authenticate)):
        from . import main
        import asyncio
        def complete():
            q=request.query_params
            with LOCK:
                record=pending.pop(q.get("state",""),None)
                if not record or record[0]<time.monotonic():
                    raise HTTPException(400,"Invalid or expired authorization; start again")
                if not q.get("code") or q.get("error"):
                    raise HTTPException(400,"Google authorization not completed")
                token=exchange({"grant_type":"authorization_code","code":q["code"],"redirect_uri":CALLBACK,"code_verifier":record[1]})
                if not token.get("refresh_token"):
                    raise HTTPException(409,"Google did not issue an offline token; reconnect")
                channels=request_json("https://www.googleapis.com/youtube/v3/channels?part=snippet&mine=true",token=token["access_token"])
                items=channels.get("items",[])
                if len(items)!=1:
                    raise HTTPException(400,"Select the intended YouTube channel in Google")
                channel=items[0]
                token.update(expires_at=time.time()+int(token.get("expires_in",3600)),channel={"id":channel["id"],"title":channel["snippet"]["title"]})
                accounts.install('youtube',token)
            return RedirectResponse("/?youtube=connected#settings",status_code=303,headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer"})
        async with main.managed_lock:
            await asyncio.to_thread(accounts.ensure_idle)
            return await asyncio.to_thread(complete)
    @r.get("/api/youtube/account")
    def account(user=Depends(authenticate)):
        with LOCK:
            data=load()
            return {"configured":CONFIG.is_file(),"connected":bool(data),"channel":data.get("channel"),"expires_at":data.get("expires_at")}
    @r.post("/api/youtube/disconnect",dependencies=[Depends(mutation)])
    def disconnect():
        raise HTTPException(409,"Use account management to switch or remove saved accounts")
    return r
