"""Encrypted account vault. Active credentials remain compatible with V2.1.
Inactive credentials are never used by chat or streaming workers.
"""
import json,os,tempfile,threading
from pathlib import Path
from fastapi import HTTPException
from . import connections
FILE=Path("/data/accounts-v23.enc")
LOCK=threading.RLock()
generations={"youtube":0,"twitch":0}

def load():
    return json.loads(connections.cipher().decrypt(FILE.read_bytes())) if FILE.exists() else {"youtube":{},"twitch":{}}
def save(data):
    fd,name=tempfile.mkstemp(dir=FILE.parent)
    try:
        with os.fdopen(fd,"wb") as f:f.write(connections.cipher().encrypt(json.dumps(data).encode()))
        os.replace(name,FILE)
    finally:
        if os.path.exists(name):os.unlink(name)
def identity(platform,token):
    if platform=="youtube":return str(token.get("channel",{}).get("id") or "")
    return str(token.get("user_id") or "")
def label(platform,token):
    if platform=="youtube":return token.get("channel",{}).get("title") or identity(platform,token)
    return token.get("login") or identity(platform,token)
def remember(platform,token,config=None):
    key=identity(platform,token)
    if not key:return
    with LOCK:
        data=load()
        row=data[platform].get(key,{})
        row["token"]=token
        if config is not None:row["connection"]=config
        data[platform][key]=row
        save(data)
def get(platform,key):
    with LOCK:
        row=load().get(platform,{}).get(key)
        if not row:raise HTTPException(404,"Saved account not found")
        return row
def listing(platform,active):
    with LOCK:
        rows=load().get(platform,{})
        return [{"id":key,"name":label(platform,row["token"]),"active":key==active,"key_configured":bool(row.get("connection",{}).get("key"))} for key,row in rows.items()]
def remove(platform,key):
    with LOCK:
        data=load();data[platform].pop(key,None);save(data)

# Account-specific OAuth context for secondary YouTube destinations.
# Context is propagated through asyncio.to_thread, never a global token swap.
from contextvars import ContextVar
from contextlib import contextmanager
yt_context=ContextVar("youtube_account",default=None)
@contextmanager
def youtube_context(key):
    token=yt_context.set(key)
    try:yield
    finally:yt_context.reset(token)
def default_connection(platform):
    return {"key":"","url":connections.URLS[platform],"auto":False,"bitrate":6000}
def set_connection(platform,key,config):
    with LOCK:
        data=load()
        if key not in data[platform]:raise HTTPException(404,"Account not saved")
        data[platform][key]["connection"]=config
        save(data)

# Mutations are serialized with both OAuth providers and the streaming preparation gate.
# The existing active token files remain the source of truth for the active account.
from fastapi import APIRouter,Depends
from pydantic import BaseModel,Field
from typing import Literal

def provider(platform):
    from . import youtube,twitch
    return youtube if platform=="youtube" else twitch

def active_config(platform):
    return connections.get(platform)

def migrate(platform):
    p=provider(platform)
    with p.LOCK:
        token=p.load()
        key=identity(platform,token)
        if key:remember(platform,token,active_config(platform))
        return key

def ensure_idle():
    # Import lazily; never change credentials during armed, active or blocked sessions.
    from . import main
    if main.managed_destinations is not None or main.managed_event or main.supervisor.tasks:
        raise HTTPException(409,"Stop OBS and clear the prepared broadcast before changing accounts")
    data=main.read_source()
    if data is None or data.get("ready"):
        raise HTTPException(409,"Stop OBS and ensure ingest is available before changing accounts")

def install(platform,token):
    """Caller holds provider lock and account mutation gate."""
    p=provider(platform)
    old=p.load()
    old_id=identity(platform,old)
    new_id=identity(platform,token)
    if not new_id:raise HTTPException(400,"Account identity unavailable")
    if old_id:remember(platform,old,active_config(platform))
    data=load()
    target=data[platform].get(new_id,{})
    cfg=target.get("connection",default_connection(platform))
    # Preserve the current channel's settings on OAuth reconnect.
    if old_id==new_id:cfg=active_config(platform)
    remember(platform,token,cfg)
    generations[platform]+=1
    # Clear the previous stream key BEFORE installing the new token.
    all_cfg=connections.load()
    all_cfg[platform]=default_connection(platform)
    connections.save(all_cfg)
    p.save(token)
    all_cfg[platform]=cfg
    connections.save(all_cfg)
    if platform=="twitch":
        p.generation+=1
        p.messages.clear()
        p.alert_status.clear()
        p.status="Connecting"
    else:
        from .livechat import chat
        chat.reset()
    from .viewer_stats import viewer_stats,stamp
    viewer_stats.data[platform]=stamp("waiting")
    return new_id

class Choice(BaseModel):
    platform:Literal["youtube","twitch"]
    account_id:str=Field(min_length=1,max_length=128)

def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/accounts")
    def list_accounts(user=Depends(authenticate)):
        result={}
        for platform in ("youtube","twitch"):
            active=migrate(platform)
            result[platform]=listing(platform,active)
        return result

    @r.post("/api/accounts/select",dependencies=[Depends(mutation)])
    async def select(item:Choice):
        from . import main
        import asyncio
        async with main.managed_lock:
            def change():
                ensure_idle()
                p=provider(item.platform)
                with p.LOCK:
                    migrate(item.platform)
                    token=get(item.platform,item.account_id)["token"]
                    install(item.platform,token)
            await asyncio.to_thread(change)
        return {"selected":True}

    @r.post("/api/accounts/remove",dependencies=[Depends(mutation)])
    async def forget(item:Choice):
        from . import main
        import asyncio
        async with main.managed_lock:
            def change():
                ensure_idle()
                p=provider(item.platform)
                with p.LOCK:
                    if identity(item.platform,p.load())==item.account_id:
                        raise HTTPException(409,"Switch to a different account before removing this saved account")
                    remove(item.platform,item.account_id)
            await asyncio.to_thread(change)
        return {"removed":True}
    return r
