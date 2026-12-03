"""Shared, on-demand YouTube chat reader with bounded in-memory history."""
import time
import threading
from fastapi import APIRouter, Depends, HTTPException
from .broadcasts import api, owned
from .youtube import LOCK, load
from . import twitch

class Chat:
    def __init__(self):
        self.lock=threading.Lock()
        self.reset()
    def reset(self):
        self.video=None
        self.channel=None
        self.chat_id=None
        self.page=None
        self.messages={}
        self.next_at=0
        self.status="Waiting for a live YouTube broadcast"
    def snapshot(self):
        tw_status,tw_messages=twitch.snapshot()
        merged=sorted(list(self.messages.values())+tw_messages,key=lambda m:m.get("time") or "")[-400:]
        return {"youtube":self.status,"twitch":tw_status,"messages":merged}
    def read(self):
        with self.lock, LOCK:
            channel=load().get("channel",{}).get("id")
            if channel!=self.channel:
                self.reset()
                self.channel=channel
            if not channel:
                self.status="Connect YouTube in Settings"
                return self.snapshot()
            now=time.monotonic()
            if now<self.next_at:
                return self.snapshot()
            self.next_at=now+15
            try:
                if not self.chat_id:
                    events=api("liveBroadcasts",{"part":"snippet,status","broadcastStatus":"active","broadcastType":"all","maxResults":50}).get("items",[])
                    active=[e for e in events if e.get("status",{}).get("lifeCycleStatus")=="live" and e.get("snippet",{}).get("liveChatId")]
                    if len(active)!=1:
                        self.status="No live chat available" if not active else "Multiple live events; select one explicitly"
                        self.next_at=now+30
                        return self.snapshot()
                    event=active[0]
                    if event["id"]!=self.video:
                        self.messages.clear()
                    self.video=event["id"]
                    self.chat_id=event["snippet"]["liveChatId"]
                    self.page=None
                params={"liveChatId":self.chat_id,"part":"id,snippet,authorDetails","maxResults":200}
                if self.page: params["pageToken"]=self.page
                result=api("liveChat/messages",params)
                self.page=result.get("nextPageToken")
                self.next_at=time.monotonic()+max(15,result.get("pollingIntervalMillis",15000)/1000)
                for item in result.get("items",[]):
                    s=item.get("snippet",{})
                    a=item.get("authorDetails",{})
                    kind=s.get("type","")
                    if kind=="messageDeletedEvent":
                        self.messages.pop(s.get("messageDeletedDetails",{}).get("deletedMessageId"),None)
                        continue
                    if kind=="userBannedEvent":
                        banned=s.get("userBannedDetails",{}).get("bannedUserDetails",{}).get("channelId")
                        if banned:
                            self.messages={k:v for k,v in self.messages.items() if v.get("author_id")!=banned}
                        continue
                    if not s.get("displayMessage"): continue
                    badges=[label for field,label in (("isChatOwner","Owner"),("isChatModerator","Mod"),("isChatSponsor","Member"),("isVerified","Verified")) if a.get(field)]
                    paid=s.get("superChatDetails",s.get("superStickerDetails",{})).get("amountDisplayString")
                    self.messages[item["id"]]={"id":item["id"],"platform":"YouTube","author":a.get("displayName","YouTube"),"author_id":a.get("channelId"),"text":s["displayMessage"],"time":s.get("publishedAt"),"badges":badges,"paid":paid}
                while len(self.messages)>200: self.messages.pop(next(iter(self.messages)))
                self.status="Connected"
                if result.get("offlineAt"):
                    self.chat_id=None
                    self.status="Broadcast ended"
                    self.messages.clear()
                    self.next_at=time.monotonic()+30
            except HTTPException as e:
                self.status=str(e.detail)
                self.next_at=time.monotonic()+60
                if any(x in self.status for x in ("liveChatEnded","liveChatDisabled","liveChatNotFound","forbidden")):
                    self.chat_id=None
                    self.messages.clear()
            return self.snapshot()

chat=Chat()
def router(authenticate):
    r=APIRouter()
    @r.get("/api/chat")
    def messages(user=Depends(authenticate)):
        return chat.read()
    return r
