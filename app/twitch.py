"""Twitch OAuth and read-only EventSub chat."""
import asyncio, json, os, secrets, tempfile, threading, time
import urllib.request, urllib.parse, urllib.error
from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from .connections import cipher
from . import accounts
from . import activity
from datetime import datetime
from websockets.asyncio.client import connect

CONFIG=Path("/run/secrets/twitch-oauth.env")
TOKEN=Path("/data/twitch-oauth.enc")
CALLBACK="https://stream.bootneckhosting.com/auth/twitch/callback"
SCOPE="user:read:chat"
WRITE_SCOPES={"user:write:chat","channel:manage:broadcast"}
ALERT_SCOPES={"moderator:read:followers","channel:read:subscriptions","bits:read"}
alert_status={}
LOCK=threading.RLock()
pending={}
messages={}
status="Not connected"
generation=0

def config():
    try:
        c=dict(line.strip().split("=",1) for line in CONFIG.read_text().splitlines() if line.strip() and not line.startswith("#"))
        return c["TWITCH_CLIENT_ID"],c["TWITCH_CLIENT_SECRET"]
    except (OSError,ValueError,KeyError):
        raise HTTPException(503,"Twitch configuration unavailable")

def req(url, body=None, token=None, client=None, form=False, method=None):
    headers={"Accept":"application/json"}
    if token: headers["Authorization"]="Bearer "+token
    if client: headers["Client-Id"]=client
    if body is not None:
        headers["Content-Type"]="application/x-www-form-urlencoded" if form else "application/json"
        body=(urllib.parse.urlencode(body) if form else json.dumps(body)).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(url,data=body,headers=headers,method=method),timeout=8) as r:
            raw=r.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raise HTTPException(e.code if e.code in (400,401,403,429) else 502,"Twitch request rejected ("+str(e.code)+")")
    except (OSError,ValueError):
        raise HTTPException(502,"Twitch request unavailable")

def exchange(body):
    cid,secret=config()
    return req("https://id.twitch.tv/oauth2/token",{**body,"client_id":cid,"client_secret":secret},form=True)

def load():
    return json.loads(cipher().decrypt(TOKEN.read_bytes())) if TOKEN.exists() else {}

def save(data):
    fd,name=tempfile.mkstemp(dir=TOKEN.parent)
    try:
        with os.fdopen(fd,"wb") as f: f.write(cipher().encrypt(json.dumps(data).encode()))
        os.replace(name,TOKEN)
    finally:
        if os.path.exists(name): os.unlink(name)

def validate():
    with LOCK:
        d=load()
        if not d: return {}
        if d.get("expires_at",0)<time.time()+90:
            n=exchange({"grant_type":"refresh_token","refresh_token":d["refresh_token"]})
            d.update(n,expires_at=time.time()+n["expires_in"])
            save(d)
        try:
            v=req("https://id.twitch.tv/oauth2/validate",token=d["access_token"])
        except HTTPException as e:
            if e.status_code==401:
                TOKEN.unlink(missing_ok=True)
            raise
        if v.get("client_id")!=config()[0] or v.get("user_id")!=d["user_id"] or SCOPE not in v.get("scopes",[]):
            TOKEN.unlink(missing_ok=True)
            raise HTTPException(401,"Reconnect Twitch")
        d["scope"]=v.get("scopes",[])
        return d

def subscribe(session,d):
    cid,_=config()
    for kind in ("channel.chat.message","channel.chat.message_delete","channel.chat.clear","channel.chat.clear_user_messages"):
        req("https://api.twitch.tv/helix/eventsub/subscriptions",{"type":kind,"version":"1","condition":{"broadcaster_user_id":d["user_id"],"user_id":d["user_id"]},"transport":{"method":"websocket","session_id":session}},d["access_token"],cid)

    specs=[("channel.follow","2","moderator:read:followers",{"broadcaster_user_id":d["user_id"],"moderator_user_id":d["user_id"]}),("channel.subscribe","1","channel:read:subscriptions",None),("channel.subscription.message","1","channel:read:subscriptions",None),("channel.subscription.gift","1","channel:read:subscriptions",None),("channel.cheer","1","bits:read",None),("channel.raid","1",None,{"to_broadcaster_user_id":d["user_id"]})]
    for kind,version,scope,condition in specs:
        if scope and scope not in d.get("scope",[]):
            alert_status[kind]="Reconnect Twitch";continue
        try:
            req("https://api.twitch.tv/helix/eventsub/subscriptions",{"type":kind,"version":version,"condition":condition or {"broadcaster_user_id":d["user_id"]},"transport":{"method":"websocket","session_id":session}},d["access_token"],cid)
            alert_status[kind]="Connected"
        except HTTPException as exc:
            alert_status[kind]="Unavailable ("+str(exc.status_code)+")"

def ingest_alert(packet,kind,e):
    name=e.get("user_name") or "Anonymous"
    if kind=="channel.follow": k,detail="follow","New follower"
    elif kind=="channel.subscribe":
        if e.get("is_gift"):return
        k,detail="subscribe","Tier "+str(e.get("tier","1000"))[0]
    elif kind=="channel.subscription.message":k,detail="resubscribe",str(e.get("cumulative_months","?"))+" months"
    elif kind=="channel.subscription.gift":k,detail="gift_subs",str(e.get("total",0))+" gifted subscriptions"
    elif kind=="channel.cheer":k,detail="bits",str(e.get("bits",0))+" Bits"
    elif kind=="channel.raid":k,detail="raid",str(e.get("viewers",0))+" viewers";name=e.get("from_broadcaster_user_name") or "Unknown"
    else:return
    t=datetime.fromisoformat(packet["metadata"]["message_timestamp"].replace("Z","+00:00")).timestamp()
    activity.emit("tw:"+packet["metadata"]["message_id"],"twitch",k,name,detail,t,account_id=str(e.get("broadcaster_user_id") or e.get("to_broadcaster_user_id") or ""))

def ingest(packet):
    p=packet["payload"]; e=p["event"]; kind=p["subscription"]["type"]
    aid=str(e.get("broadcaster_user_id") or e.get("to_broadcaster_user_id") or "")
    if aid and aid!=str(load().get("user_id") or ""):return
    if not kind.startswith("channel.chat."):
        try: ingest_alert(packet,kind,e)
        except Exception: pass
        return
    with LOCK:
        if kind=="channel.chat.message_delete": messages.pop(e.get("message_id"),None); return
        if kind=="channel.chat.clear": messages.clear(); return
        if kind=="channel.chat.clear_user_messages":
            for k in list(messages):
                if messages[k]["author_id"]==e.get("target_user_id"): messages.pop(k)
            return
        badges=[{"broadcaster":"Owner","moderator":"Mod","subscriber":"Subscriber","vip":"VIP","founder":"Founder"}.get(b["set_id"],b["set_id"]) for b in e.get("badges",[])]
        bits=(e.get("cheer") or {}).get("bits")
        messages[e["message_id"]]={"id":e["message_id"],"platform":"Twitch","account_id":aid,"author":e.get("chatter_user_name","Twitch"),"author_id":e.get("chatter_user_id"),"text":e.get("message",{}).get("text",""),"time":packet["metadata"]["message_timestamp"],"badges":badges,"paid":str(bits)+" Bits" if bits else None}
        while len(messages)>200: messages.pop(next(iter(messages)))

def snapshot():
    with LOCK: return status,list(messages.values())

async def worker():
    global status
    while True:
        ws=None
        try:
            g=generation
            d=await asyncio.to_thread(validate)
            if g!=generation:continue
            if not d:
                status="Not connected"; await asyncio.sleep(5); continue
            status="Connecting"
            ws=await connect("wss://eventsub.wss.twitch.tv/ws",ping_interval=None,open_timeout=10)
            welcome=json.loads(await asyncio.wait_for(ws.recv(),10))
            session=welcome["payload"]["session"]
            await asyncio.to_thread(subscribe,session["id"],d)
            if g!=generation:continue
            status="Connected"
            checked=time.monotonic(); last=time.monotonic()
            timeout=session.get("keepalive_timeout_seconds",30)+5
            while g==generation:
                if time.monotonic()-checked>=3500:
                    if not await asyncio.to_thread(validate): break
                    checked=time.monotonic()
                try: packet=json.loads(await asyncio.wait_for(ws.recv(),5))
                except asyncio.TimeoutError:
                    if time.monotonic()-last>timeout: raise RuntimeError("Keepalive timeout")
                    continue
                last=time.monotonic()
                kind=packet["metadata"]["message_type"]
                if kind=="notification" and g==generation: ingest(packet)
                elif kind=="revocation":
                    revoked=packet.get("payload",{}).get("subscription",{}).get("type","")
                    if revoked.startswith("channel.chat."): raise RuntimeError("Chat subscription revoked")
                    alert_status[revoked]="Revoked; reconnect Twitch"
                elif kind=="session_reconnect":
                    url=packet["payload"]["session"]["reconnect_url"]
                    parsed=urllib.parse.urlsplit(url)
                    if parsed.scheme!="wss" or parsed.hostname!="eventsub.wss.twitch.tv": raise RuntimeError("Invalid reconnect URL")
                    new=await connect(url,ping_interval=None,open_timeout=10)
                    try:
                        hello=json.loads(await asyncio.wait_for(new.recv(),10))
                        timeout=hello["payload"]["session"].get("keepalive_timeout_seconds",30)+5
                    except BaseException:
                        await new.close(); raise
                    await ws.close(); ws=new; last=time.monotonic()
        except asyncio.CancelledError: raise
        except Exception:
            if g==generation:status="Disconnected; retrying"
        finally:
            if ws is not None: await ws.close()
        await asyncio.sleep(5)

def router(authenticate,mutation):
    r=APIRouter()
    @r.post("/api/twitch/connect",dependencies=[Depends(mutation)])
    def start():
        cid,_=config()
        state=secrets.token_urlsafe(32)
        with LOCK:
            pending.clear(); pending[state]=time.monotonic()+600
        return {"url":"https://id.twitch.tv/oauth2/authorize?"+urllib.parse.urlencode({"client_id":cid,"redirect_uri":CALLBACK,"response_type":"code","scope":" ".join([SCOPE,*sorted(WRITE_SCOPES|ALERT_SCOPES)]),"state":state,"force_verify":"true"})}
    @r.get("/auth/twitch/callback")
    async def callback(request:Request,user=Depends(authenticate)):
        from . import main
        import asyncio
        def complete():
            global generation
            q=request.query_params
            with LOCK:
                if pending.pop(q.get("state",""),0)<time.monotonic() or not q.get("code"):
                    raise HTTPException(400,"Invalid or expired authorization")
                d=exchange({"grant_type":"authorization_code","code":q["code"],"redirect_uri":CALLBACK})
                v=req("https://id.twitch.tv/oauth2/validate",token=d["access_token"])
                if SCOPE not in v.get("scopes",[]) or v.get("client_id")!=config()[0] or not v.get("user_id"):
                    raise HTTPException(400,"Invalid Twitch authorization")
                d.update(scope=v["scopes"],user_id=v["user_id"],login=v["login"],expires_at=time.time()+d["expires_in"])
                accounts.install('twitch',d)
            return RedirectResponse("/#settings",status_code=303,headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer"})
        async with main.managed_lock:
            await asyncio.to_thread(accounts.ensure_idle)
            return await asyncio.to_thread(complete)
    @r.get("/api/twitch/account")
    def account(user=Depends(authenticate)):
        with LOCK:
            d=load()
            return {"connected":bool(d),"login":d.get("login"),"status":status,"write_enabled":WRITE_SCOPES.issubset(d.get("scope",[])),"alerts_enabled":ALERT_SCOPES.issubset(d.get("scope",[])),"alert_status":dict(alert_status)}
    @r.post("/api/twitch/disconnect",dependencies=[Depends(mutation)])
    def disconnect():
        raise HTTPException(409,"Use account management to switch or remove saved accounts")
    return r
