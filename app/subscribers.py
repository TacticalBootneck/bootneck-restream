"""Recent public YouTube subscribers; baseline on first observation, never invent names."""
import asyncio,time
from datetime import datetime
from . import youtube,activity
from .broadcasts import api

status="Waiting for a connected YouTube channel"

def poll():
    with youtube.LOCK:
        channel=youtube.load().get("channel",{}).get("id")
        if not channel:return "YouTube not connected"
        result=api("subscriptions",{"part":"snippet,subscriberSnippet","myRecentSubscribers":"true","maxResults":50})
    key="subscriber_baseline:"+channel
    prior=activity.get(key,None)
    current=[str(x["id"]) for x in result.get("items",[]) if x.get("id")]
    seen=set(prior or [])
    if prior is not None:
        for x in result.get("items",[]):
            sid=x.get("id")
            if not sid or sid in seen:continue
            sn=x.get("snippet",{});sub=x.get("subscriberSnippet",{})
            name=sub.get("title")
            if not name:continue
            try:t=datetime.fromisoformat(sn["publishedAt"].replace("Z","+00:00")).timestamp()
            except (KeyError,ValueError,TypeError):continue
            activity.emit("ys:"+channel+":"+sid,"youtube","youtube_subscribe",name,"Public subscription",t,account_id=channel)
    activity.put(key,list(dict.fromkeys(current+(prior or [])))[:1000])
    return "Public subscriber monitoring active"

async def worker():
    global status
    while True:
        try:status=await asyncio.to_thread(poll)
        except Exception:status="Public subscriber feed unavailable; retrying"
        await asyncio.sleep(60)
