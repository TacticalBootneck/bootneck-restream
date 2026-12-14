"""Additional explicitly selected YouTube destinations. No automatic account switching."""
import asyncio,re
from pydantic import BaseModel,Field
from fastapi import HTTPException,APIRouter,Depends
from . import accounts,youtube,broadcasts,connections
from .livechat import Chat
from .viewer_stats import youtube_stats,stamp

class Target(BaseModel):
    account_id:str=Field(min_length=1,max_length=128)
    video_id:str=Field(pattern=r"^[A-Za-z0-9_-]{11}$")
    stream_id:str=Field(default="",max_length=100)

def scoped(aid,fn,*args):
    with accounts.youtube_context(aid):
        return fn(*args)

def prepare(target,primary_id):
    if target.account_id==primary_id:
        raise HTTPException(409,"Additional YouTube output must use a different saved channel")
    row=accounts.get("youtube",target.account_id)
    token=row["token"]
    if accounts.identity("youtube",token)!=target.account_id:
        raise HTTPException(409,"Saved YouTube identity mismatch")
    with youtube.LOCK,accounts.youtube_context(target.account_id):
        sid=target.stream_id or broadcasts.automatic_stream(target.video_id,row.get("connection",{}).get("key",""))
        credentials=broadcasts.route_credentials(target.video_id,sid)
        return {"account_id":target.account_id,"channel_name":accounts.label("youtube",token),"video_id":target.video_id,"stream_id":sid,"event":credentials["event"]}

def credentials(row):
    return scoped(row["account_id"],broadcasts.route_credentials,row["video_id"],row["stream_id"],False)

def verify_retry(row):
    return scoped(row["account_id"],broadcasts.verify_route,row["video_id"],row["stream_id"],True)

def activate(row):
    return scoped(row["account_id"],broadcasts.activation_state,row["video_id"],row["stream_id"])

def finish(row,allow_end=True):
    def check():
        with youtube.LOCK:
            try:event=broadcasts.summary(broadcasts.owned(row["video_id"]))
            except HTTPException as exc:
                if exc.status_code==404:return {"state":"missing"}
                raise
            if event["state"] in ("live","testing") and allow_end:
                return broadcasts.transition(row["video_id"],"complete")
            return event
    return scoped(row["account_id"],check)

def worker_id(row):return "youtube:"+row["account_id"]

# A dedicated reader per extra account, with a scoped OAuth context for its entire lifetime.
class ExtraChat(Chat):
    def __init__(self,row):
        super().__init__()
        self.row=row
    def discover(self):
        with youtube.LOCK:
            event=broadcasts.owned(self.row["video_id"])
            if event.get("status",{}).get("lifeCycleStatus")!="live":return self.row["account_id"],None
            return self.row["account_id"],event.get("snippet",{}).get("liveChatId")
    def interested(self):return True

readers={}
stats={}
tasks={}
async def observe(row):
    aid=row["account_id"]
    reader=ExtraChat(row)
    readers[aid]=reader
    async def poll_stats():
        while True:
            try:stats[aid]=await asyncio.to_thread(youtube_stats,row["video_id"])
            except Exception:stats[aid]=stamp("unavailable",account_id=aid)
            await asyncio.sleep(30)
    with accounts.youtube_context(aid):
        chat_task=asyncio.create_task(reader.worker())
        try:await poll_stats()
        finally:
            chat_task.cancel()
            await asyncio.gather(chat_task,return_exceptions=True)
            readers.pop(aid,None);stats.pop(aid,None)

def start_observers(rows):
    for row in rows:
        aid=row["account_id"]
        if aid not in tasks:tasks[aid]=asyncio.create_task(observe(row))
async def stop_observers():
    pending=list(tasks.values());tasks.clear()
    for task in pending:task.cancel()
    if pending:await asyncio.gather(*pending,return_exceptions=True)

def router(authenticate):
    r=APIRouter()
    @r.get("/api/accounts/youtube/{account_id}/events")
    def events(account_id:str,user=Depends(authenticate)):
        with youtube.LOCK,accounts.youtube_context(account_id):
            if accounts.identity("youtube",youtube.load())!=account_id:raise HTTPException(409,"Account mismatch")
            result=broadcasts.api("liveBroadcasts",{"part":broadcasts.PART,"broadcastStatus":"upcoming","broadcastType":"all","maxResults":50})
            return {"events":[broadcasts.summary(x) for x in result.get("items",[]) if x.get("snippet",{}).get("channelId")==account_id],"more":bool(result.get("nextPageToken"))}
    return r
