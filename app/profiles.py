"""Persistent non-secret broadcast presets; loading never arms or publishes."""
import json, os, tempfile, threading, re
from pathlib import Path
from typing import Literal
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, model_validator
FILE=Path("/data/profiles-v2.json")
LOCK=threading.RLock()
class Profile(BaseModel):
    name:str=Field(min_length=1,max_length=80)
    destinations:list[Literal["youtube","twitch"]]=Field(min_length=1,max_length=2)
    mode:Literal["existing","new"]="existing"
    visibility:Literal["private","unlisted","public"]="private"
    title:str=Field(default="",max_length=100)
    description:str=Field(default="",max_length=5000)
    tags:str=Field(default="",max_length=1000)
    twitch_title:str=Field(default="",max_length=140)
    twitch_tags:str=Field(default="",max_length=500)
    twitch_category_id:str=Field(default="",max_length=32)
    twitch_category_name:str=Field(default="",max_length=100)
    share_title:bool=True
    youtube_channel_id:str=Field(default="",max_length=100)
    @model_validator(mode="after")
    def validate_profile(self):
        if not self.name.strip() or len(set(self.destinations))!=len(self.destinations):
            raise ValueError("Invalid profile")
        if self.twitch_category_id and not self.twitch_category_id.isdigit():
            raise ValueError("Invalid category")
        return self

def load():
    return json.loads(FILE.read_text()) if FILE.exists() else {}
def save(data):
    fd,name=tempfile.mkstemp(dir=FILE.parent)
    try:
        with os.fdopen(fd,"w") as f: json.dump(data,f)
        os.replace(name,FILE)
    finally:
        if os.path.exists(name): os.unlink(name)
def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/profiles")
    def profiles(user=Depends(authenticate)):
        with LOCK: return load()
    @r.put("/api/profiles/{key}",dependencies=[Depends(mutation)])
    def put(key:str,profile:Profile):
        if not re.fullmatch(r"[a-z0-9-]{1,80}",key): raise HTTPException(400,"Invalid profile ID")
        with LOCK:
            data=load()
            if len(data)>=50 and key not in data: raise HTTPException(409,"Profile limit reached")
            data[key]=profile.model_dump()
            save(data)
        return {"saved":True}
    @r.delete("/api/profiles/{key}",dependencies=[Depends(mutation)])
    def delete(key:str):
        with LOCK:
            data=load(); data.pop(key,None); save(data)
        return {"deleted":True}
    return r
