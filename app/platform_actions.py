"""Authenticated Twitch metadata and unified chat writes."""
import threading,time
from typing import Literal
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from . import twitch, accounts, youtube
from .broadcasts import api
from .youtube import LOCK
from .livechat import chat
from . import dock

class TwitchMetadata(BaseModel):
    title:str=Field(min_length=1,max_length=140)
    game_id:str=Field(pattern=r"^[0-9]+$",max_length=32)
    tags:list[str]=Field(max_length=10)

class ChatMessage(BaseModel):
    destination:str=Field(min_length=1,max_length=140)
    text:str=Field(min_length=1,max_length=500)
    account_ids:dict[str,str]=Field(default_factory=dict)

def tw_request(path,params=None,body=None,method=None,scope=None):
    with twitch.LOCK:
        d=twitch.validate()
        if not d: raise HTTPException(409,"Connect Twitch first")
        if scope and scope not in d.get("scope",[]):
            raise HTTPException(403,"Reconnect Twitch to grant the required permission")
        from urllib.parse import urlencode
        params=dict(params or {})
        if path=="channels": params["broadcaster_id"]=d["user_id"]
        if path=="chat/messages": body={**body,"broadcaster_id":d["user_id"],"sender_id":d["user_id"]}
        return twitch.req("https://api.twitch.tv/helix/"+path+("?"+urlencode(params) if params else ""),body,d["access_token"],twitch.config()[0],method=method)

SEND_LOCK=threading.Lock()
last_sent=0.0
def send(item):
    global last_sent
    msg=item.text.strip()
    if not msg: raise HTTPException(400,"Enter a message")
    if item.destination not in ("youtube","twitch","both") and not item.destination.startswith("youtube:"):
        raise HTTPException(400,"Unknown reply destination")
    if item.destination!="twitch" and len(msg)>200:
        raise HTTPException(400,"YouTube messages must be 200 characters or fewer")
    with SEND_LOCK:
        if time.monotonic()-last_sent<2: raise HTTPException(429,"Wait two seconds before sending again")
        last_sent=time.monotonic()
        results={}
        if item.destination.startswith("youtube:"):
            from . import main,multi_outputs,broadcasts
            aid=item.destination.split(":",1)[1]
            with LOCK:
                row=next((x for x in main.managed_extra if x["account_id"]==aid),None)
                if not row or item.account_ids.get(item.destination)!=aid or main.managed_phase!="live":
                    return {item.destination:{"sent":False,"error":"Additional destination no longer selected or live"}}
                try:
                    with accounts.youtube_context(aid):
                        event=broadcasts.owned(row["video_id"])
                        cid=event.get("snippet",{}).get("liveChatId")
                        if not cid or event.get("status",{}).get("lifeCycleStatus")!="live":raise HTTPException(409,"Additional broadcast is not live")
                        api("liveChat/messages",{"part":"snippet"},"POST",{"snippet":{"liveChatId":cid,"type":"textMessageEvent","textMessageDetails":{"messageText":msg}}})
                    return {item.destination:{"sent":True}}
                except HTTPException as e:return {item.destination:{"sent":False,"error":str(e.detail)}}
                except Exception:return {item.destination:{"sent":False,"error":"Request failed; check channel before retrying"}}
        for platform in ("youtube","twitch"):
            if item.destination not in (platform,"both"): continue
            try:
                from . import main
                if main.managed_destinations is not None and platform not in main.managed_destinations:
                    raise HTTPException(409,"Destination not selected")
                if platform=="youtube":
                    with LOCK:
                        actual=accounts.identity("youtube",youtube.load())
                        if not actual or item.account_ids.get("youtube")!=actual:raise HTTPException(409,"YouTube account changed; refresh chat before sending")
                        if main.managed_event:
                            from . import broadcasts
                            event=broadcasts.owned(main.managed_event)
                            cid=event.get("snippet",{}).get("liveChatId") if event.get("status",{}).get("lifeCycleStatus")=="live" else None
                        else: _,cid=chat.discover()
                        if not cid: raise HTTPException(409,"No single active YouTube chat")
                        api("liveChat/messages",{"part":"snippet"},"POST",{"snippet":{"liveChatId":cid,"type":"textMessageEvent","textMessageDetails":{"messageText":msg}}})
                else:
                    with twitch.LOCK:
                        actual=accounts.identity("twitch",twitch.load())
                        if not actual or item.account_ids.get("twitch")!=actual:raise HTTPException(409,"Twitch account changed; refresh chat before sending")
                        result=tw_request("chat/messages",body={"message":msg},method="POST",scope="user:write:chat")
                    row=result.get("data",[{}])[0]
                    if not row.get("is_sent"): raise HTTPException(400,"Twitch did not accept the message")
                results[platform]={"sent":True}
            except HTTPException as e: results[platform]={"sent":False,"error":str(e.detail)}
            except Exception: results[platform]={"sent":False,"error":"Request failed; check platform before retrying"}
        return results

def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/twitch/metadata")
    def metadata(user=Depends(authenticate)):
        return tw_request("channels")["data"][0]
    @r.get("/api/twitch/categories")
    def categories(q:str,user=Depends(authenticate)):
        if not 1<=len(q.strip())<=100: raise HTTPException(400,"Enter a category name")
        result=tw_request("search/categories",{"query":q,"first":20})
        return [{"id":x["id"],"name":x["name"]} for x in result.get("data",[])]
    @r.put("/api/twitch/metadata",dependencies=[Depends(mutation)])
    def update(item:TwitchMetadata):
        if any(not t or len(t)>25 or any(c.isspace() for c in t) for t in item.tags):
            raise HTTPException(400,"Twitch tags must be 1–25 characters without spaces")
        tw_request("channels",body=item.model_dump(),method="PATCH",scope="channel:manage:broadcast")
        return {"saved":True}
    @r.post("/api/chat/send",dependencies=[Depends(mutation)])
    def reply(item:ChatMessage): return send(item)
    return r
