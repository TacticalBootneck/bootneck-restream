"""Encrypted account vault. Active credentials remain compatible with V2.1.
Inactive credentials are never used by chat or streaming workers.
"""
import json,os,tempfile,threading
from pathlib import Path
from fastapi import HTTPException
from . import connections
FILE=Path("/data/accounts-v23.enc")
LOCK=threading.RLock()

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
