"""Recovery settings and bounded operational event journal."""
import time, json, os, tempfile, threading
from pathlib import Path
from collections import deque
from pydantic import BaseModel,Field
from fastapi import APIRouter,Depends,HTTPException
VERSION="2.2.0-preview"
FILE=Path("/data/reliability-v22.json")
LOCK=threading.RLock()
journal=deque(maxlen=100)
class Settings(BaseModel):
    grace_seconds:int=Field(default=45,ge=0,le=180)
    discord_enabled:bool=False
def settings():
    with LOCK:
        try:return Settings.model_validate_json(FILE.read_text())
        except FileNotFoundError:return Settings()
def save(item):
    with LOCK:
        fd,name=tempfile.mkstemp(dir=FILE.parent)
        try:
            with os.fdopen(fd,"w") as f:f.write(item.model_dump_json())
            os.replace(name,FILE)
        finally:
            if os.path.exists(name):os.unlink(name)
def record(kind,detail):
    journal.append({"time":time.time(),"kind":kind,"detail":detail})
class Disconnect:
    def __init__(self):self.since=None
    def update(self,ready,active,now,grace):
        if not active:
            self.since=None
            return None
        if ready is None:return None
        if ready:
            if self.since is not None:
                self.since=None
                return "recover"
            return None
        if self.since is None:
            self.since=now
            if grace>0:return "wait"
        if now-self.since>=grace:
            self.since=None
            return "end"
        return None
def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/reliability")
    def get(user=Depends(authenticate)):
        return {"version":VERSION,"settings":settings().model_dump(),"events":list(journal)}
    @r.put("/api/reliability",dependencies=[Depends(mutation)])
    def update(item:Settings):
        save(item)
        return {"saved":True}
    return r
