"""Shared low-latency chat reader, with REST fallback."""
import asyncio
import time
import grpc
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException
from .broadcasts import api
from .youtube import LOCK, load, access_token
from . import twitch, yt_wire_pb2 as wire
from .viewer_stats import viewer_stats
from . import activity, accounts

def timestamp(m):
    try: return datetime.fromisoformat(m.get("time","").replace("Z","+00:00")).timestamp()
    except (ValueError,TypeError,AttributeError): return 0

class Chat:
    def __init__(self):
        self.last_view=0
        self.collect_live=lambda:False
        self.reset()
    def reset(self):
        self.channel=None
        self.chat_id=None
        self.page=None
        self.messages={}
        self.status="Waiting for a live YouTube broadcast"
        self.last_success=None
        self.reconnecting_since=None
    def interested(self):
        return self.collect_live() or time.monotonic()-self.last_view<45
    def display_status(self):
        if self.reconnecting_since is not None and self.last_success is not None and time.monotonic()-self.reconnecting_since<20:
            return "Connected · renewing chat connection"
        return self.status
    def healthy(self,mode):
        self.last_success=time.monotonic()
        self.reconnecting_since=None
        self.status="Connected · "+mode
    def connecting(self):
        if self.reconnecting_since is None: self.reconnecting_since=time.monotonic()
        self.status="Reconnecting chat" if self.last_success is not None else "Connecting chat"
    def read(self):
        self.last_view=time.monotonic()
        tw_status,tw_messages=twitch.snapshot()
        from . import main
        # Only the prepared destinations are visible during a managed session.
        enabled=main.managed_destinations
        chosen={}
        for p in ("youtube","twitch"):
            if enabled is not None and p not in enabled:continue
            token=accounts.provider(p).load()
            aid=accounts.identity(p,token)
            if aid:chosen[p]={"id":aid,"name":accounts.label(p,token)}
        from . import multi_outputs
        extra={row['account_id']:row for row in main.managed_extra}
        selected={p:v['id'] for p,v in chosen.items()}
        selected_yt={row['account_id'] for row in extra.values()}
        if 'youtube' in selected:selected_yt.add(selected['youtube'])
        try: alerts=activity.chat_entries({**selected,'youtube':selected_yt})
        except Exception: alerts=[]
        messages=[]
        secondary=[m for aid,reader in multi_outputs.readers.items() if aid in extra for m in reader.messages.values()]
        for m in list(self.messages.values())+tw_messages+alerts+secondary:
            p=m["platform"].lower()
            aid=m.get("account_id")
            if p=="youtube" and aid in extra:
                messages.append({**m,"channel_name":extra[aid]["channel_name"]})
            elif aid and selected.get(p)==aid:
                messages.append({**m,"channel_name":chosen[p]["name"]})
        merged={(m["platform"],m["account_id"],m["id"]):m for m in messages}
        stats=viewer_stats.snapshot()
        for p in ("youtube","twitch"):
            if p not in chosen or (stats[p].get("account_id") and stats[p]["account_id"]!=selected[p]):
                stats[p]={"status":"waiting","viewers":None,"views":None}
        return {"extra_youtube":[{"id":aid,"name":row["channel_name"],"event":row["event"],"audience":multi_outputs.stats.get(aid,{}),"chat":multi_outputs.readers[aid].display_status() if aid in multi_outputs.readers else "Waiting"} for aid,row in extra.items()],"youtube":self.display_status() if "youtube" in chosen else "Not selected","twitch":tw_status if "twitch" in chosen else "Not selected","accounts":chosen,"audience":stats,"messages":sorted(merged.values(),key=timestamp)[-400:]}
    def apply(self, items, account_id=None):
        account_id=account_id or self.channel or ""
        for item in items:
            s=item.get("snippet",{}); a=item.get("authorDetails",{}); kind=s.get("type")
            if kind in ("messageDeletedEvent","tombstone"):
                self.messages.pop(s.get("messageDeletedDetails",{}).get("deletedMessageId",item["id"]),None)
                continue
            if kind=="userBannedEvent":
                banned=s.get("userBannedDetails",{}).get("bannedUserDetails",{}).get("channelId")
                if banned: self.messages={k:v for k,v in self.messages.items() if v.get("author_id")!=banned}
                continue
            kinds={"superChatEvent":"super_chat","superStickerEvent":"super_sticker","newSponsorEvent":"member","memberMilestoneChatEvent":"member_milestone","membershipGiftingEvent":"gift_membership"}
            if kind in kinds:
                try:
                    t=datetime.fromisoformat(s["publishedAt"].replace("Z","+00:00")).timestamp()
                    paid=s.get("superChatDetails") or s.get("superStickerDetails") or {}
                    detail=" · ".join(dict.fromkeys(x for x in (paid.get("amountDisplayString"),s.get("displayMessage")) if x))
                    activity.emit("yt:"+item["id"],"youtube",kinds[kind],a.get("displayName"),detail,t,account_id=account_id)

                except Exception: pass
            if not s.get("displayMessage"): continue
            badges=[label for field,label in (("isChatOwner","Owner"),("isChatModerator","Mod"),("isChatSponsor","Member"),("isVerified","Verified")) if a.get(field)]
            paid=s.get("superChatDetails",s.get("superStickerDetails",{})).get("amountDisplayString")
            self.messages[item["id"]]={"id":item["id"],"platform":"YouTube","account_id":account_id,"author":a.get("displayName") or "YouTube","author_id":a.get("channelId"),"text":s["displayMessage"],"time":s.get("publishedAt"),"badges":badges,"paid":paid}
        while len(self.messages)>200: self.messages.pop(next(iter(self.messages)))
    def discover(self):
        with LOCK:
            channel=load().get("channel",{}).get("id")
            if not channel: return None,None
            events=api("liveBroadcasts",{"part":"snippet,status","broadcastStatus":"active","broadcastType":"all","maxResults":50}).get("items",[])
            active=[e for e in events if e.get("status",{}).get("lifeCycleStatus")=="live" and e.get("snippet",{}).get("liveChatId")]
            return channel,active[0]["snippet"]["liveChatId"] if len(active)==1 else None
    def credentials(self):
        with LOCK: return load().get("channel",{}).get("id"),access_token()
    async def stream(self):
        generation=accounts.generations["youtube"]
        channel,token=await asyncio.to_thread(self.credentials)
        if generation!=accounts.generations["youtube"]:return
        if channel!=self.channel: return
        async with grpc.aio.secure_channel("dns:///youtube.googleapis.com:443",grpc.ssl_channel_credentials()) as conn:
            rpc=conn.unary_stream("/youtube.api.v3.V3DataLiveChatMessageService/StreamList",request_serializer=wire.Request.SerializeToString,response_deserializer=wire.Response.FromString)
            request=wire.Request(live_chat_id=self.chat_id,part=["id","snippet","authorDetails"])
            if self.page: request.page_token=self.page
            call=rpc(request,metadata=(("authorization","Bearer "+token),),timeout=900)
            self.connecting()
            try:
                while self.interested():
                    task=asyncio.ensure_future(call.read())
                    try:
                        while not task.done():
                            await asyncio.wait({task},timeout=2)
                            if not self.interested() or await asyncio.to_thread(lambda:load().get("channel",{}).get("id"))!=self.channel:
                                return
                        response=task.result()
                    finally:
                        if not task.done(): task.cancel(); await asyncio.gather(task,return_exceptions=True)
                    if generation!=accounts.generations["youtube"] or channel!=self.channel:return
                    if response is grpc.aio.EOF: return
                    self.healthy("streaming")
                    if response.next_page_token: self.page=response.next_page_token
                    items=[]
                    for x in response.items:
                        s=x.snippet; a=x.author_details
                        if s.type==4: self.chat_id=None; self.messages.clear(); return
                        items.append({"id":x.id,"snippet":{"type":{2:"tombstone",10:"userBannedEvent",7:"newSponsorEvent",15:"superChatEvent",16:"superStickerEvent",17:"memberMilestoneChatEvent",18:"membershipGiftingEvent"}.get(s.type,"message"),"displayMessage":s.display_message,"publishedAt":s.published_at,"userBannedDetails":{"bannedUserDetails":{"channelId":s.user_banned_details.banned_user_details.channel_id}},"superChatDetails":{"amountDisplayString":s.super_chat_details.amount_display_string or s.super_sticker_details.amount_display_string}},"authorDetails":{"displayName":a.display_name,"channelId":a.channel_id or s.author_channel_id,"isChatOwner":a.is_chat_owner,"isChatModerator":a.is_chat_moderator,"isChatSponsor":a.is_chat_sponsor,"isVerified":a.is_verified}})
                    self.apply(items,channel)
                    if response.offline_at: self.chat_id=None; self.messages.clear(); return
            finally: call.cancel()
    async def worker(self):
        fallback_until=0
        short_ends=0
        while True:
            try:
                if not self.interested():
                    self.reset(); await asyncio.sleep(2); continue
                generation=accounts.generations["youtube"]
                channel,cid=await asyncio.to_thread(self.discover)
                if generation!=accounts.generations["youtube"]:continue
                if channel!=self.channel or cid!=self.chat_id:
                    self.reset(); self.channel=channel; self.chat_id=cid
                if not cid:
                    self.reconnecting_since=None
                    self.last_success=None
                    self.status="No live chat available" if channel else "Connect YouTube in Settings"
                    await asyncio.sleep(15); continue
                if time.monotonic()>=fallback_until:
                    try:
                        started=time.monotonic()
                        await self.stream()
                        if generation!=accounts.generations["youtube"]:continue
                        if self.chat_id and self.interested() and time.monotonic()-started<10:
                            short_ends+=1
                        else: short_ends=0
                        if short_ends>=3:
                            # Repeated short clean closures: use the proven REST reader temporarily.
                            fallback_until=time.monotonic()+300
                            short_ends=0
                            self.page=None
                        else:
                            self.connecting()
                            await asyncio.sleep(2)
                            continue
                    except grpc.aio.AioRpcError as e:
                        if e.code()==grpc.StatusCode.RESOURCE_EXHAUSTED:
                            self.reconnecting_since=None
                            self.status="YouTube quota/rate limit; backing off"; await asyncio.sleep(60); continue
                        if e.code()==grpc.StatusCode.DEADLINE_EXCEEDED: continue
                        self.page=None
                        short_ends=0
                        fallback_until=time.monotonic()+300
                params={"liveChatId":cid,"part":"id,snippet,authorDetails","maxResults":200}
                if self.page: params["pageToken"]=self.page
                result=await asyncio.to_thread(api,"liveChat/messages",params)
                if generation!=accounts.generations["youtube"]:continue
                self.page=result.get("nextPageToken")
                self.apply(result.get("items",[]),channel)
                self.healthy("polling fallback")
                if result.get("offlineAt"): self.reset()
                await asyncio.sleep(max(15,result.get("pollingIntervalMillis",15000)/1000))
            except asyncio.CancelledError: raise
            except Exception:
                self.reconnecting_since=None
                self.status="YouTube chat unavailable; retrying"; self.page=None
                await asyncio.sleep(30)

chat=Chat()
def router(authenticate):
    r=APIRouter()
    @r.get("/api/chat")
    async def messages(user=Depends(authenticate)):
        return chat.read()
    return r
