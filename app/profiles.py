"""Persistent non-secret broadcast presets; loading never arms or publishes."""
import json, os, tempfile, threading, re, asyncio
from . import accounts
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
    youtube_channel_id:str=Field(default="",max_length=128)
    twitch_account_id:str=Field(default="",max_length=128)
    accent:Literal["gold","green","neutral"]="neutral"
    youtube_edit_existing:bool=False
    twitch_edit:bool=False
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
def bindings(profile):
    return {"youtube":profile.youtube_channel_id,"twitch":profile.twitch_account_id}

def resolve(profile):
    """Resolve every destination before changing any active account."""
    result={}
    for platform in profile.destinations:
        key=bindings(profile)[platform]
        if not key:
            raise HTTPException(409,"Legacy profile needs explicit "+platform+" account selection; resave it before loading")
        accounts.migrate(platform)
        row=accounts.get(platform,key)
        if accounts.identity(platform,row["token"])!=key:
            raise HTTPException(409,"Saved account identity mismatch")
        result[platform]=row
    return result

def apply_profile(profile):
    from . import youtube,twitch
    accounts.ensure_idle()
    with youtube.LOCK,twitch.LOCK:
        selected=resolve(profile)
        # Validate all accounts before the first mutation; never arm a broadcast here.
        for platform,row in selected.items():
            p=accounts.provider(platform)
            if accounts.identity(platform,p.load())!=bindings(profile)[platform]:
                accounts.install(platform,row["token"])
        return {platform:{"id":bindings(profile)[platform],"name":accounts.label(platform,row["token"])} for platform,row in selected.items()}

def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/profiles")
    def profiles(user=Depends(authenticate)):
        with LOCK: return load()
    @r.put("/api/profiles/{key}",dependencies=[Depends(mutation)])
    async def put(key:str,profile:Profile):
        if not re.fullmatch(r"[a-z0-9-]{1,80}",key): raise HTTPException(400,"Invalid profile ID")
        from . import main
        async with main.managed_lock:
            def write():
                accounts.ensure_idle()
                resolve(profile)
                with LOCK:
                    data=load()
                    if len(data)>=50 and key not in data: raise HTTPException(409,"Profile limit reached")
                    data[key]=profile.model_dump()
                    save(data)
            await asyncio.to_thread(write)
        return {"saved":True}

    @r.post("/api/profiles/{key}/apply",dependencies=[Depends(mutation)])
    async def apply(key:str):
        from . import main
        async with main.managed_lock:
            with LOCK: raw=load().get(key)
            if raw is None: raise HTTPException(404,"Profile not found")
            profile=Profile.model_validate(raw)
            selected=await asyncio.to_thread(apply_profile,profile)
        return {"profile":profile.model_dump(),"accounts":selected}
    @r.delete("/api/profiles/{key}",dependencies=[Depends(mutation)])
    def delete(key:str):
        with LOCK:
            data=load(); data.pop(key,None); save(data)
        return {"deleted":True}
    return r
