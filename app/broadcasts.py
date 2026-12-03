"""YouTube event preparation. Never starts an encoder or transitions an event live."""
import json
import re
import urllib.request
import urllib.parse
import urllib.error
from datetime import datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from .youtube import access_token, LOCK, load

BASE="https://www.googleapis.com/youtube/v3/"
PART="snippet,status,contentDetails"
def api(resource, params, method="GET", body=None, mime="application/json", upload=False):
    url=("https://www.googleapis.com/upload/youtube/v3/" if upload else BASE)+resource+"?"+urllib.parse.urlencode(params)
    token=access_token()
    data=json.dumps(body).encode() if isinstance(body,dict) else body
    req=urllib.request.Request(url,data=data,method=method,headers={"Authorization":"Bearer "+token,"Content-Type":mime,"Accept":"application/json"})
    try:
        with urllib.request.urlopen(req,timeout=20) as response:
            return json.load(response)
    except urllib.error.HTTPError as e:
        reason="requestRejected"
        try:
            reason=json.load(e)["error"]["errors"][0]["reason"]
        except (ValueError, KeyError, IndexError, TypeError):
            pass
        raise HTTPException(400 if e.code==400 else 502,"YouTube: "+str(reason)[:100])
    except (OSError,ValueError):
        raise HTTPException(502,"YouTube unavailable; check Studio before retrying a write")

def summary(item):
    s=item.get("snippet",{}); st=item.get("status",{}); c=item.get("contentDetails",{})
    return {"id":item["id"],"title":s.get("title",""),"description":s.get("description",""),"scheduled":s.get("scheduledStartTime"),"privacy":st.get("privacyStatus"),"state":st.get("lifeCycleStatus"),"bound":bool(c.get("boundStreamId")),"auto_start":c.get("enableAutoStart"),"url":"https://www.youtube.com/watch?v="+item["id"]}

def owned(video_id):
    if not re.fullmatch(r"[A-Za-z0-9_-]{11}",video_id):
        raise HTTPException(400,"Invalid broadcast ID")
    items=api("liveBroadcasts",{"part":PART,"id":video_id}).get("items",[])
    channel=load().get("channel",{}).get("id")
    if len(items)!=1 or items[0].get("snippet",{}).get("channelId")!=channel:
        raise HTTPException(404,"Broadcast not found on connected channel")
    return items[0]

class NewEvent(BaseModel):
    title:str=Field(min_length=1,max_length=100)
    description:str=Field(default="",max_length=5000)
    scheduled:datetime
    privacy:str="private"
    made_for_kids:bool
class Metadata(BaseModel):
    title:str=Field(min_length=1,max_length=100)
    description:str=Field(default="",max_length=5000)
    tags:list[str]=Field(default_factory=list,max_length=50)

def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/youtube/broadcasts")
    def events(user=Depends(authenticate)):
        with LOCK:
            result=api("liveBroadcasts",{"part":PART,"broadcastStatus":"upcoming","broadcastType":"all","maxResults":50})
            return {"events":[summary(x) for x in result.get("items",[])],"more":bool(result.get("nextPageToken"))}
    @r.post("/api/youtube/broadcasts",dependencies=[Depends(mutation)])
    def create(item:NewEvent):
        if item.privacy not in ("private","unlisted","public") or item.scheduled.tzinfo is None or item.scheduled<=datetime.now(timezone.utc):
            raise HTTPException(400,"Choose valid visibility and a future start time")
        with LOCK:
            result=api("liveBroadcasts",{"part":PART},"POST",{"snippet":{"title":item.title,"description":item.description,"scheduledStartTime":item.scheduled.astimezone(timezone.utc).isoformat()},"status":{"privacyStatus":item.privacy,"selfDeclaredMadeForKids":item.made_for_kids},"contentDetails":{"enableAutoStart":False,"enableAutoStop":False}})
            return summary(result)
    @r.get("/api/youtube/broadcasts/{video_id}")
    def details(video_id:str,user=Depends(authenticate)):
        with LOCK:
            item=summary(owned(video_id))
            videos=api("videos",{"part":"snippet","id":video_id}).get("items",[])
            item["tags"]=videos[0]["snippet"].get("tags",[]) if videos else []
            return item
    @r.put("/api/youtube/broadcasts/{video_id}",dependencies=[Depends(mutation)])
    def metadata(video_id:str,item:Metadata):
        with LOCK:
            owned(video_id)
            videos=api("videos",{"part":"snippet","id":video_id}).get("items",[])
            if not videos: raise HTTPException(404,"Video metadata unavailable")
            old=videos[0]["snippet"]
            snippet={k:old[k] for k in ("categoryId","defaultLanguage","defaultAudioLanguage") if k in old}
            snippet.update(title=item.title,description=item.description,tags=item.tags)
            api("videos",{"part":"snippet"},"PUT",{"id":video_id,"snippet":snippet})
            return {"saved":True}
    @r.post("/api/youtube/broadcasts/{video_id}/thumbnail",dependencies=[Depends(mutation)])
    async def thumbnail(video_id:str,request:Request):
        mime=request.headers.get("content-type","")
        if mime not in ("image/png","image/jpeg"): raise HTTPException(400,"Choose PNG or JPEG")
        data=bytearray()
        async for chunk in request.stream():
            data.extend(chunk)
            if len(data)>2*1024*1024: raise HTTPException(413,"Thumbnail exceeds 2 MiB")
        if not (mime=="image/png" and data.startswith(bytes.fromhex("89504e470d0a1a0a")) or mime=="image/jpeg" and data.startswith(bytes.fromhex("ffd8ff"))):
            raise HTTPException(400,"Invalid image")
        import asyncio
        def upload():
            with LOCK:
                owned(video_id)
                api("thumbnails/set",{"videoId":video_id,"uploadType":"media"},"POST",bytes(data),mime,True)
        await asyncio.to_thread(upload)
        return {"saved":True}
    return r
