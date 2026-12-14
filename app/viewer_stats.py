"""Shared viewer statistics, independent of chat transport and never used to control broadcasts."""
import asyncio
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from . import youtube, twitch, accounts
from .broadcasts import api

def count(value):
    try:
        n=int(value)
        return n if n>=0 else None
    except (TypeError,ValueError): return None

def stamp(status, **values):
    return {"status":status,"viewers":None,"views":None,"updated_at":datetime.now(timezone.utc).isoformat(),**values}

def youtube_stats(preferred=None):
    with youtube.LOCK:
        channel=youtube.load().get("channel",{}).get("id")
        if not channel: return stamp("not_connected")
        events=api("liveBroadcasts",{"part":"id,snippet,status","broadcastStatus":"active","broadcastType":"all","maxResults":50})
        live=[e for e in events.get("items",[]) if e.get("status",{}).get("lifeCycleStatus")=="live" and e.get("snippet",{}).get("channelId")==channel]
        if preferred:
            live=[e for e in live if e["id"]==preferred]
        if not live: return stamp("offline")
        if len(live)!=1 or (events.get("nextPageToken") and not preferred): return stamp("ambiguous")
        video=api("videos",{"part":"snippet,statistics,liveStreamingDetails","id":live[0]["id"]}).get("items",[])
        if len(video)!=1 or video[0].get("snippet",{}).get("channelId")!=channel: return stamp("unavailable")
        v=video[0]
        return stamp("live",account_id=channel,viewers=count(v.get("liveStreamingDetails",{}).get("concurrentViewers")),views=count(v.get("statistics",{}).get("viewCount")))

def twitch_stats():
    with twitch.LOCK:
        d=twitch.validate()
        if not d: return stamp("not_connected")
        streams=twitch.req("https://api.twitch.tv/helix/streams?"+urlencode({"user_id":d["user_id"]}),token=d["access_token"],client=twitch.config()[0]).get("data",[])
        if not streams: return stamp("offline")
        return stamp("live",account_id=str(d["user_id"]),viewers=count(streams[0].get("viewer_count")))

class ViewerStats:
    def __init__(self):
        self.data={"youtube":stamp("waiting"),"twitch":stamp("waiting")}
    async def worker(self,chat,selected):
        while True:
            if time.monotonic()-chat.last_view>45:
                self.data={"youtube":stamp("waiting"),"twitch":stamp("waiting")}
                await asyncio.sleep(5)
                continue
            for key,fn,args in (("youtube",youtube_stats,(selected(),)),("twitch",twitch_stats,())):
                generation=accounts.generations[key]
                try: result=await asyncio.to_thread(fn,*args)
                except Exception: result=stamp("unavailable")
                if generation==accounts.generations[key]:self.data[key]=result
            await asyncio.sleep(30)
    def snapshot(self):
        return {k:dict(v) for k,v in self.data.items()}

viewer_stats=ViewerStats()
