"""YouTube event preparation and explicit lifecycle controls."""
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
        return save_metadata(video_id,item)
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
    @r.get("/api/youtube/streams")
    def streams(user=Depends(authenticate)):
        with LOCK:
            result=api("liveStreams",{"part":"id,snippet,status","mine":"true","maxResults":50})
            return {"streams":[{"id":x["id"],"title":x["snippet"]["title"],"state":x.get("status",{}).get("streamStatus")} for x in result.get("items",[])]}
    return r

def choose_stream(event, streams, saved_key="", preferred_id=""):
    """Prefer a previously bound horizontal ingest, then the saved/default key. Never guess among ambiguous streams."""
    bound=event.get("contentDetails",{}).get("boundStreamId")
    eligible=[s for s in streams if s.get("status",{}).get("streamStatus")!="active" and "vertical" not in s.get("snippet",{}).get("title","").casefold()]
    for target in (preferred_id,bound):
        if target:
            matches=[s for s in eligible if s["id"]==target]
            if len(matches)==1: return matches[0]["id"]
            if target==preferred_id: raise HTTPException(409,"Preferred YouTube ingest unavailable; check Settings")
    matches=[s for s in eligible if saved_key and s.get("cdn",{}).get("ingestionInfo",{}).get("streamName")==saved_key]
    if len(matches)==1: return matches[0]["id"]
    defaults=[s for s in eligible if s.get("snippet",{}).get("title","").strip().casefold()=="default stream key"]
    if len(defaults)==1: return defaults[0]["id"]
    if len(eligible)==1: return eligible[0]["id"]
    raise HTTPException(409,"Could not identify a unique default YouTube ingest. Choose one in advanced settings.")

def automatic_stream(video_id, saved_key="", preferred_id=""):
    with LOCK:
        event=owned(video_id)
        items=[]
        params={"part":"id,snippet,cdn,status","mine":"true","maxResults":50}
        for _ in range(10):
            page=api("liveStreams",params)
            items.extend(page.get("items",[]))
            if not page.get("nextPageToken"): break
            params["pageToken"]=page["nextPageToken"]
        return choose_stream(event,items,saved_key,preferred_id)

def route_credentials(video_id, stream_id, rebind=True):
    """Bind only explicitly controlled events. Never modify visibility or auto-start."""
    with LOCK:
        event=owned(video_id)
        details=event.get("contentDetails",{})
        if event["status"]["lifeCycleStatus"] not in ("created","ready"):
            raise HTTPException(409,"Event is not ready for preparation")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}",stream_id):
            raise HTTPException(400,"Invalid stream ID")
        items=api("liveStreams",{"part":"snippet,cdn,status","id":stream_id}).get("items",[])
        if len(items)!=1 or items[0]["snippet"]["channelId"]!=load()["channel"]["id"]:
            raise HTTPException(404,"Stream not owned by connected channel")
        stream=items[0]
        if stream.get("status",{}).get("streamStatus")=="active":
            raise HTTPException(409,"Ingest already active")
        ingest=stream["cdn"]["ingestionInfo"]
        url=ingest.get("rtmpsIngestionAddress","")
        key=ingest.get("streamName","")
        parsed=urllib.parse.urlsplit(url)
        if parsed.scheme!="rtmps" or parsed.hostname not in ("a.rtmps.youtube.com","b.rtmps.youtube.com","x.rtmps.youtube.com") or parsed.port not in (None,443) or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path.rstrip("/")!="/live2" or not re.fullmatch(r"[A-Za-z0-9_./=-]{1,512}",key):
            raise HTTPException(409,"Unsupported secure YouTube ingest")
        # A reusable ingest can be shared by several scheduled broadcasts.
        # Do not send video if another event could automatically go live.
        verify_competitors(video_id,stream_id)
        if details.get("boundStreamId")!=stream_id:
            if not rebind: raise HTTPException(409,"Selected event binding changed; prepare again")
            api("liveBroadcasts/bind",{"part":PART,"id":video_id,"streamId":stream_id},"POST")
        verified=verify_route(video_id,stream_id)
        return {"url":"rtmps://"+parsed.hostname+":443/live2","key":key,"event":verified,"stream_id":stream_id}

def transition(video_id, target):
    with LOCK:
        event=owned(video_id)
        state=event["status"]["lifeCycleStatus"]
        if target=="live":
            if state not in ("ready","testing"):
                raise HTTPException(409,"Broadcast not ready")
            sid=event.get("contentDetails",{}).get("boundStreamId")
            streams=api("liveStreams",{"part":"status","id":sid}).get("items",[]) if sid else []
            if not streams or streams[0]["status"]["streamStatus"]!="active":
                raise HTTPException(409,"YouTube has not received the ingest yet")
        elif target=="complete":
            if state not in ("live","testing"):
                raise HTTPException(409,"Broadcast is not live or testing")
        else:
            raise HTTPException(400,"Unsupported transition")
        return summary(api("liveBroadcasts/transition",{"part":PART,"id":video_id,"broadcastStatus":target},"POST"))

def save_metadata(video_id,item):
    with LOCK:
        owned(video_id)
        videos=api("videos",{"part":"snippet","id":video_id}).get("items",[])
        if not videos: raise HTTPException(404,"Video metadata unavailable")
        old=videos[0]["snippet"]
        tags=list(dict.fromkeys(t.strip() for t in item.tags if t.strip()))
        if sum(len(t)+(2 if " " in t else 0) for t in tags)+max(0,len(tags)-1)>500:
            raise HTTPException(400,"YouTube tags exceed the 500-character total limit")
        snippet={k:old[k] for k in ("categoryId","defaultLanguage","defaultAudioLanguage") if k in old}
        snippet.update(title=item.title.strip(),description=item.description,tags=tags)
        api("videos",{"part":"snippet"},"PUT",{"id":video_id,"snippet":snippet})
        items=api("videos",{"part":"snippet","id":video_id}).get("items",[])
        if not items: raise HTTPException(502,"Metadata write accepted but readback unavailable")
        actual=items[0]["snippet"]
        verified={"title":actual.get("title")==snippet["title"],"description":actual.get("description","")==snippet["description"],"tags":sorted(actual.get("tags",[]))==sorted(tags)}
        if not all(verified.values()):
            raise HTTPException(409,{"message":"YouTube metadata did not match after saving","verified":verified})
        return {"saved":True,"verified":verified,"actual":{"title":actual["title"],"description":actual.get("description",""),"tags":actual.get("tags",[])}}

def verify_competitors(video_id, stream_id):
    for status in ("upcoming","active"):
        params={"part":PART,"broadcastStatus":status,"broadcastType":"all","maxResults":50}
        for _ in range(20):
            result=api("liveBroadcasts",params)
            for other in result.get("items",[]):
                if other["id"]==video_id: continue
                details=other.get("contentDetails",{})
                state=other.get("status",{}).get("lifeCycleStatus")
                if details.get("boundStreamId")==stream_id and (details.get("enableAutoStart") is not False or state in ("live","testing","liveStarting","testStarting")):
                    raise HTTPException(409,"Another broadcast can use this ingest: "+other.get("snippet",{}).get("title",other["id"])+". Disable its auto-start or use a different ingest.")
            token=result.get("nextPageToken")
            if not token: break
            params["pageToken"]=token
        else: raise HTTPException(409,"Could not verify all competing broadcasts")

def verify_route(video_id,stream_id,allow_live=False):
    with LOCK:
        event=owned(video_id)
        details=event.get("contentDetails",{})
        state=event.get("status",{}).get("lifeCycleStatus")
        if state not in (("created","ready","testing","live","liveStarting") if allow_live else ("created","ready")):
            raise HTTPException(409,"Selected broadcast is no longer available for this action")
        if details.get("boundStreamId")!=stream_id:
            raise HTTPException(409,"Selected event ingest binding changed; clear and prepare again")
        verify_competitors(video_id,stream_id)
        return summary(event)


def activation_state(video_id,stream_id):
    """Native auto-start is honoured; manual events are transitioned by the server."""
    with LOCK:
        event=verify_route(video_id,stream_id,allow_live=True)
        if event["state"]=="live": return event
        if event["state"]=="liveStarting": return event
        if event["auto_start"] is True: return event
        streams=api("liveStreams",{"part":"status","id":stream_id}).get("items",[])
        if streams and streams[0].get("status",{}).get("streamStatus")=="active" and event["state"] in ("ready","testing"):
            return transition(video_id,"live")
        return event
