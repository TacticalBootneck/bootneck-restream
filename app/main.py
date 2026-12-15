import os
import asyncio
import time
import re
import json
import urllib.request
from urllib.parse import urlsplit
from . import connections
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel
from .streaming import Supervisor, PLATFORMS

supervisor = Supervisor()
security = HTTPBasic()
@asynccontextmanager
async def lifespan(app):
    if len(os.getenv("ADMIN_PASSWORD", "")) < 16:
        raise RuntimeError("ADMIN_PASSWORD must contain at least 16 characters")
    restore_managed()
    task = asyncio.create_task(watch_source())
    twitch_task = asyncio.create_task(twitch.worker())
    chat_reader.collect_live=lambda: bool(source_state.get('ready') and managed_event and managed_phase in ('waiting_youtube','live'))
    youtube_chat_task = asyncio.create_task(chat_reader.worker())
    subscriber_task=asyncio.create_task(subscribers.worker())
    audience_task = asyncio.create_task(viewer_stats.worker(chat_reader,lambda:managed_event))
    telemetry_task = asyncio.create_task(monitor.worker(lambda:dict(source_state),managed_status,lambda:dict(supervisor.states)))
    try:
        yield
    finally:
        task.cancel()
        twitch_task.cancel()
        youtube_chat_task.cancel()
        telemetry_task.cancel()
        audience_task.cancel()
        subscriber_task.cancel()
        await asyncio.gather(task, twitch_task, youtube_chat_task, telemetry_task, audience_task, subscriber_task, return_exceptions=True)
        await multi_outputs.stop_observers()
        await supervisor.close()

app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

from .sessions import authenticate
from . import sessions
from fastapi.responses import RedirectResponse

@app.exception_handler(401)
async def login_required(request:Request,exc):
    if request.url.path in ('/','/chat'):
        return RedirectResponse('/login',303)
    return JSONResponse({'detail':exc.detail},status_code=401,headers={'Cache-Control':'no-store'})

def mutation(request: Request, user=Depends(authenticate)):
    if request.headers.get("x-bootneck-action") != "1":
        raise HTTPException(403, "Missing action header")

app.include_router(sessions.router(mutation))
from . import obs_credentials
app.include_router(obs_credentials.router(mutation))
from . import activity, subscribers
app.include_router(activity.router(authenticate,mutation))

from .youtube import router as youtube_router
app.include_router(youtube_router(authenticate, mutation))
from .broadcasts import router as broadcast_router, route_credentials, transition, owned, summary, automatic_stream, verify_route, activation_state
from .youtube import LOCK
managed_event = None
managed_extra=[]
managed_destinations = None
managed_stream_id = None
managed_details = None
managed_error = None
managed_phase = 'idle'
managed_deadline = 0.0
managed_next_check = 0.0
managed_file = Path("/data/managed-session.json")

def persist_managed():
    import tempfile
    if managed_destinations is None:
        managed_file.unlink(missing_ok=True)
        return
    fd,name=tempfile.mkstemp(dir=managed_file.parent)
    try:
        with os.fdopen(fd,"w") as out:
            json.dump({"video_id":managed_event,"destinations":managed_destinations,"stream_id":managed_stream_id,"details":managed_details,"extra":managed_extra},out)
        os.replace(name,managed_file)
    finally:
        if os.path.exists(name): os.unlink(name)

def restore_managed():
    global managed_event,managed_destinations,managed_stream_id,managed_details,managed_error,managed_phase,managed_extra
    if not managed_file.exists(): return
    # Fail closed after restart; require clear/reprepare instead of automatically publishing.
    managed_destinations=[]
    managed_phase="blocked"
    managed_error="Previous managed session interrupted. Stop OBS, clear session and prepare the intended event again."
    try:
        data=json.loads(managed_file.read_text())
        managed_event=data.get("video_id")
        managed_destinations=data.get("destinations") or []
        managed_stream_id=data.get("stream_id")
        managed_details=data.get("details")
        managed_extra=data.get("extra") or []
    except (OSError,ValueError,TypeError):
        pass

def clear_managed_state():
    global managed_event,managed_destinations,managed_stream_id,managed_details,managed_error,managed_phase
    managed_event=managed_destinations=managed_stream_id=managed_details=managed_error=None
    managed_phase='idle'
    managed_extra=[]
    persist_managed()

managed_lock = asyncio.Lock()
app.include_router(broadcast_router(authenticate, mutation))
from .livechat import router as chat_router, chat as chat_reader
from . import dock
from fastapi.responses import JSONResponse
app.include_router(chat_router(authenticate))
from . import twitch
app.include_router(twitch.router(authenticate, mutation))
from . import platform_actions
app.include_router(platform_actions.router(authenticate, mutation))
from . import profiles, accounts, multi_outputs
app.include_router(multi_outputs.router(authenticate))
from . import youtube
app.include_router(accounts.router(authenticate,mutation))
from .telemetry import monitor
from .viewer_stats import viewer_stats
app.include_router(profiles.router(authenticate,mutation))

@app.get('/api/telemetry')
async def telemetry(user=Depends(authenticate)):
    return monitor.snapshot()

class Selection(BaseModel):
    quality: str = "1440p"
    bitrate: int = 6000

@app.get("/", response_class=HTMLResponse)
def index(user=Depends(authenticate)):
    return Path(__file__).with_name("index.html").read_text()

@app.get("/api/status")
def status(user=Depends(authenticate)):
    return {p: {**supervisor.states.get(p, {"state": "stopped"}),
                "configured": bool(connections.get(p)["key"] and connections.get(p)["url"])} for p in PLATFORMS}

@app.post("/api/start/{platform}", dependencies=[Depends(mutation)])
async def start(platform: str, selection: Selection):
    try:
        if platform not in PLATFORMS: raise ValueError('Unknown platform')
        if managed_destinations is not None: raise ValueError('Managed session selected; use Broadcasts controls')
        if platform=='youtube': raise ValueError('Select and prepare the exact YouTube broadcast in Broadcasts')
        await supervisor.start(platform, selection.quality, selection.bitrate, connections.get(platform))
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"accepted": True}

@app.post("/api/stop/{platform}", dependencies=[Depends(mutation)])
async def stop(platform: str):
    if platform not in PLATFORMS:
        raise HTTPException(404)
    await supervisor.stop(platform)
    return {"accepted": True}

@app.get("/chat", response_class=HTMLResponse)
def chat(user=Depends(authenticate)):
    return Path(__file__).with_name("chat.html").read_text()

class Connection(BaseModel):
    account_id: str = ""
    key: str = ""
    url: str
    auto: bool = False
    bitrate: int = 6000
    clear: bool = False

@app.get("/api/connections")
def connection_list(user=Depends(authenticate)):
    result={}
    for p in PLATFORMS:
        if p in ("youtube","twitch"):
            provider=accounts.provider(p)
            with provider.LOCK:
                token=provider.load()
                cfg=connections.get(p)
                result[p]={k:v for k,v in cfg.items() if k!="key"} | {"configured":bool(cfg["key"]),"account_id":accounts.identity(p,token),"account_name":accounts.label(p,token)}
        else:
            cfg=connections.get(p)
            result[p]={k:v for k,v in cfg.items() if k!="key"} | {"configured":bool(cfg["key"])}
    return result

@app.post("/api/connections/{platform}", dependencies=[Depends(mutation)])
async def update_connection(platform: str, item: Connection):
    async with managed_lock:
        return await asyncio.to_thread(save_connection,platform,item)

def save_connection(platform: str, item: Connection):
    if platform not in PLATFORMS: raise HTTPException(404)
    accounts.ensure_idle()
    if platform in ("youtube","twitch"):
        provider=accounts.provider(platform)
        with provider.LOCK:
            token=provider.load()
            aid=accounts.identity(platform,token)
            if not aid or item.account_id!=aid:
                raise HTTPException(409,"Account changed. Reload Settings and verify the channel before saving.")
            result=save_connection_config(platform,item)
            accounts.remember(platform,token,connections.get(platform))
            return result
    return save_connection_config(platform,item)

def save_connection_config(platform: str, item: Connection):
    if platform in supervisor.tasks and not supervisor.tasks[platform].done():
        raise HTTPException(409,"Stop destination before editing")
    allowed={"youtube":{"rtmps://a.rtmps.youtube.com:443/live2","rtmps://b.rtmps.youtube.com:443/live2"},"twitch":{"rtmp://live.twitch.tv/app","rtmps://live.twitch.tv/app"},"kick":{connections.URLS["kick"]}}
    if item.url not in allowed[platform]: raise HTTPException(400,"Unsupported ingest endpoint")
    import re
    key="" if item.clear else (item.key or connections.get(platform)["key"])
    if key and (len(key)>512 or not re.fullmatch(r"[A-Za-z0-9_./=-]+",key)):
        raise HTTPException(400,"Invalid stream key format")
    if item.auto: raise HTTPException(400,"Prepare an explicit broadcast instead of enabling legacy auto-start")
    if not 1000<=item.bitrate<=(8000 if platform=="kick" else 6000): raise HTTPException(400,"Invalid bitrate")
    data=connections.load()
    data[platform]={"key":key,"url":item.url,"auto":item.auto,"bitrate":item.bitrate}
    connections.save(data)
    return {"saved":True}


source_state={"ready":False,"known":False}
def read_source():
    try:
        with urllib.request.urlopen("http://media:9997/v3/paths/get/live",timeout=2) as response:
            return json.load(response)
    except urllib.error.HTTPError as e:
        if e.code==404: return {"ready":False}
        return None
    except (OSError,ValueError): return None

@app.get("/api/input")
def input_state(user=Depends(authenticate)):
    return source_state

def reset_managed_destinations():
    global managed_destinations
    managed_destinations=None

async def automatic_begin():
    global managed_phase,managed_error,managed_details,managed_deadline,managed_next_check
    async with managed_lock:
        if managed_phase!="armed" or managed_error or not managed_destinations: return
        try:
            managed_phase="starting"
            if managed_event:
                credentials=await asyncio.to_thread(route_credentials,managed_event,managed_stream_id,False)
                managed_details=credentials["event"]
                latest=await asyncio.to_thread(read_source)
                if not latest or not latest.get("ready"):
                    managed_phase="armed"
                    return
                extra_credentials=[]
                for row in managed_extra:
                    cred=await asyncio.to_thread(multi_outputs.credentials,row)
                    if cred["key"]==credentials["key"] or any(cred["key"]==other["key"] for _,other in extra_credentials):
                        raise HTTPException(409,"YouTube outputs resolved to the same ingest key; no output started")
                    extra_credentials.append((row,cred))
                latest=await asyncio.to_thread(read_source)
                if not latest or not latest.get("ready"):
                    managed_phase="armed";return
                await supervisor.start("youtube","1440p",6000,credentials,retry_guard=lambda:verify_route(managed_event,managed_stream_id,True))
                for row,cred in extra_credentials:
                    await supervisor.start("youtube","1440p",6000,cred,worker_id=multi_outputs.worker_id(row),retry_guard=lambda row=row:multi_outputs.verify_retry(row))
                multi_outputs.start_observers(managed_extra)
                managed_deadline=time.monotonic()+120
                managed_next_check=0
                managed_phase="waiting_youtube"
            else:
                await start_selected_twitch()
                managed_phase="live"
            persist_managed()
        except Exception as exc:
            await block_managed(exc)

async def start_selected_twitch():
    if "twitch" in (managed_destinations or []) and "twitch" not in supervisor.tasks:
        cfg=connections.get("twitch")
        await supervisor.start("twitch","1080p",cfg["bitrate"],cfg)

async def block_managed(exc):
    global managed_error,managed_phase
    managed_error=str(exc.detail) if isinstance(exc,HTTPException) else str(exc) if isinstance(exc,ValueError) else "Automatic streaming failed; check selected event and try again."
    managed_phase="blocked"
    for p in list(supervisor.tasks): await supervisor.stop(p)
    await multi_outputs.stop_observers()
    persist_managed()

async def automatic_check():
    global managed_phase,managed_details,managed_next_check
    async with managed_lock:
        if managed_phase!="waiting_youtube" or managed_error: return
        if time.monotonic()<managed_next_check: return
        managed_next_check=time.monotonic()+5
        try:
            if time.monotonic()>managed_deadline: raise HTTPException(409,"YouTube did not confirm the selected broadcast live within 120 seconds")
            event=await asyncio.to_thread(activation_state,managed_event,managed_stream_id)
            managed_details=event
            all_live=event["state"]=="live"
            for row in managed_extra:
                row["event"]=await asyncio.to_thread(multi_outputs.activate,row)
                all_live=all_live and row["event"]["state"]=="live"
            if all_live:
                latest=await asyncio.to_thread(read_source)
                if not latest or not latest.get("ready"): return
                await start_selected_twitch()
                managed_phase="live"
                persist_managed()
        except HTTPException as exc:
            # A transient not-ready response from the API is retried, not redirected.
            if exc.status_code==409 and str(exc.detail) in ("Broadcast not ready","YouTube has not received the ingest yet"): return
            await block_managed(exc)
        except Exception as exc:
            await block_managed(exc)

async def automatic_end():
    global managed_phase,managed_error,managed_details
    async with managed_lock:
        for p in list(supervisor.tasks): await supervisor.stop(p)
        await multi_outputs.stop_observers()
        if managed_destinations is None: return
        if managed_phase=="armed": return
        failures=[]
        async def finish_one(fn,label):
            deadline=time.monotonic()+65
            while True:
                event=await asyncio.to_thread(fn)
                if event["state"] in ("complete","missing","revoked","created","ready"):return event
                if time.monotonic()>=deadline:raise HTTPException(409,label+" end status not confirmed")
                await asyncio.sleep(3)
        if managed_event:
            def finish_primary():
                with LOCK:
                    try:event=summary(owned(managed_event))
                    except HTTPException as exc:
                        if exc.status_code==404:return {"state":"missing"}
                        raise
                    if event["state"] in ("live","testing"):return transition(managed_event,"complete")
                    return event
            try:managed_details=await finish_one(finish_primary,"Primary YouTube")
            except Exception:failures.append("Primary YouTube")
        for row in managed_extra:
            try:row["event"]=await finish_one(lambda row=row:multi_outputs.finish(row),row["channel_name"])
            except Exception:failures.append(row["channel_name"])
        if failures:
            await block_managed(HTTPException(409,"End not confirmed for "+", ".join(failures)+". Retry ending or check Studio."))
        else:clear_managed_state()


async def watch_source():
    previous=None
    previous_bytes=None
    previous_time=None
    while True:
        data=await asyncio.to_thread(read_source)
        ready=None if data is None else bool(data.get("ready"))
        now=time.monotonic()
        count=data.get("bytesReceived") if ready else None
        bitrate=round((count-previous_bytes)*8/(now-previous_time)/1000) if isinstance(count,int) and isinstance(previous_bytes,int) and count>=previous_bytes and previous_time is not None and now>previous_time else None
        previous_bytes,previous_time=count,now
        source_state.update(ready=bool(ready),known=ready is not None,bitrate_kbps=bitrate,tracks=data.get("tracks",[]) if ready else [],ready_time=data.get("readyTime") if ready else None)
        if ready is not None:
            if ready and managed_destinations is not None:
                if managed_phase=="armed": await automatic_begin()
                if managed_phase=="waiting_youtube": await automatic_check()
            if previous is True and not ready:
                await automatic_end()
            previous=ready
        await asyncio.sleep(2)

@app.get("/preview/{asset}")
def preview(asset: str, request: Request, user=Depends(authenticate)):
    # Fixed internal origin and single path; no arbitrary URL or path traversal.
    if not re.fullmatch(r"[A-Za-z0-9_-]+\.(?:m3u8|mp4|m4s|ts)",asset):
        raise HTTPException(404)
    query=request.url.query
    if query and not re.fullmatch(r"(?:_HLS_(?:msn|part)=\d+|_HLS_skip=(?:YES|v2))(?:&(?:_HLS_(?:msn|part)=\d+|_HLS_skip=(?:YES|v2)))*",query):
        raise HTTPException(400)
    try:
        upstream=urllib.request.urlopen("http://media:8888/live/"+asset+("?" + query if query else ""),timeout=12)
    except urllib.error.HTTPError as e:
        raise HTTPException(e.code if e.code in (400,404,503) else 502)
    except OSError:
        raise HTTPException(503,"Preview unavailable")
    def chunks():
        with upstream:
            while True:
                chunk=upstream.read(65536)
                if not chunk: break
                yield chunk
    return StreamingResponse(chunks(),media_type=upstream.headers.get("Content-Type","application/octet-stream"),headers={"Cache-Control":"private, no-store","X-Content-Type-Options":"nosniff"})

@app.get("/assets/hls.min.js")
def hls_script(user=Depends(authenticate)):
    return Response(Path("/opt/player/hls.min.js").read_bytes(),media_type="application/javascript",headers={"X-Content-Type-Options":"nosniff"})


# Public informational pages only; dashboard and operational APIs remain authenticated.
def public_page(title, body):
    return HTMLResponse(f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{title} | Bootneck Restream</title><style>body{{font:17px/1.65 system-ui;background:#0c1118;color:#e7edf5;max-width:780px;margin:48px auto;padding:0 24px}}a{{color:#a6d2ff}}h1,h2{{line-height:1.3}}nav{{margin-top:32px;border-top:1px solid #40546a;padding-top:16px}}</style></head><body><main><h1>{title}</h1>{body}</main><nav><a href="/about">About</a> · <a href="/privacy">Privacy policy</a> · <a href="/terms">Terms of service</a> · <a href="/">Private dashboard</a></nav></body></html>""",headers={"X-Content-Type-Options":"nosniff","Referrer-Policy":"no-referrer"})

@app.get("/about",response_class=HTMLResponse)
def public_about():
    return public_page("Bootneck Restream","""<p>Bootneck Restream is a private, self-hosted streaming management application operated by Bootneck for its own channels. It receives a single OBS video feed and distributes it to configured streaming platforms. Google OAuth enables the operator to connect a YouTube channel; broadcast preparation is available; chat features are under development.</p><p>This is not a public sign-up service. The operational dashboard requires administrator authentication.</p><p>Contact: <a href="mailto:info@bootneckinc.com">info@bootneckinc.com</a>.</p>""")

@app.get("/privacy",response_class=HTMLResponse)
def public_privacy():
    return public_page("Privacy policy","""<p>Effective 3 December 2026. Bootneck Restream is a private streaming application operated by Bootneck. Contact: <a href="mailto:info@bootneckinc.com">info@bootneckinc.com</a>.</p><h2>Google and YouTube data</h2><p>When the administrator connects YouTube, the application requests YouTube account management permission through Google OAuth. It currently retrieves the authorised channel name and ID and stores these alongside OAuth access and refresh tokens. Tokens and channel details are stored encrypted on the self-hosted OVH server. The OAuth client credentials are stored separately with restricted file access. Google account passwords are not collected.</p><p>The application uses this information to establish and maintain the authorised YouTube connection. The application also retrieves upcoming broadcast details and video tags, creates scheduled broadcasts and updates metadata and thumbnails at the administrator's request. These details are displayed in the private dashboard; they are not persistently cached locally. The operator may explicitly send chat messages and update Twitch channel metadata. When the private chat page is open, the application retrieves live YouTube chat messages, author names, channel identifiers, membership and moderator indicators, and paid message amounts. Twitch account linking uses chat and optional channel management permissions and encrypted OAuth token storage; Twitch messages, author names, badges and Bits amounts are retrieved using EventSub. Up to 200 recent messages per platform are held in temporary memory, not written to disk, and cleared on detected broadcast end or account change.</p><h2>Sharing and security</h2><p>Google user data is not sold or used for advertising. OAuth credentials are sent to Google to authenticate API requests; the connected channel details are shown to the authenticated administrator. OVH provides hosting infrastructure. The application also sends the operator's selected video and audio feed to configured streaming platforms using saved stream keys. Access is restricted to the administrator and holders of separately revocable chat dock links for reading or explicitly sending chat messages only. Server infrastructure may retain operational logs.</p><h2>Retention and deletion</h2><p>OAuth data is retained while the account remains linked. Use Disconnect account in the dashboard to revoke access and remove the stored OAuth data, or revoke access through <a href="https://myaccount.google.com/permissions">Google account permissions</a>. If you revoke access through Google directly, contact the operator to remove the local stored copy. For deletion requests or privacy questions email <a href="mailto:info@bootneckinc.com">info@bootneckinc.com</a>.</p><p>Use of Google API data is subject to the <a href="https://developers.google.com/terms/api-services-user-data-policy">Google API Services User Data Policy</a>, including applicable Limited Use requirements. See also <a href="https://policies.google.com/privacy">Google's privacy policy</a>.</p>""")

@app.get("/terms",response_class=HTMLResponse)
def public_terms():
    return public_page("Terms of service","""<p>Effective 3 December 2026. Bootneck Restream is a private streaming management tool for authorised operator use. No public accounts or paid subscriptions are offered.</p><p>Use the service only with accounts, streams and content you are authorised to manage. Users must comply with applicable platform terms, including the <a href="https://www.youtube.com/t/terms">YouTube Terms of Service</a>. YouTube API Services are used by this application.</p><p>The service is provided as available; availability and third-party platform access are not guaranteed. Nothing in these terms excludes rights that cannot lawfully be excluded. Access may be withdrawn for security or operational reasons.</p><p>For questions contact <a href="mailto:info@bootneckinc.com">info@bootneckinc.com</a>.</p>""")


class ManagedSelection(BaseModel):
    video_id: str
    account_ids: dict[str,str] | None = None
    extra_youtube: list[multi_outputs.Target] = []
    stream_id: str = ""
    destinations: list[str] | None = None

@app.get("/api/youtube/managed")
def managed_status(user=Depends(authenticate)):
    return {"video_id":managed_event,"destinations":managed_destinations,"event":managed_details,"error":managed_error,"phase":managed_phase,"extra":[{**row,"worker":supervisor.states.get(multi_outputs.worker_id(row),{}).get("state","stopped")} for row in managed_extra],"worker":supervisor.states.get("youtube",{}).get("state","stopped")}

@app.post("/api/youtube/managed/prepare",dependencies=[Depends(mutation)])
async def prepare_managed(item:ManagedSelection):
    global managed_event, managed_destinations, managed_stream_id, managed_details, managed_error, managed_phase, managed_extra
    async with managed_lock:
        if managed_event or managed_destinations is not None or source_state["ready"] or not source_state["known"] or "youtube" in supervisor.tasks:
            raise HTTPException(409,"Stop OBS and clear existing managed selection first")
        destinations=item.destinations if item.destinations is not None else ["youtube"]
        if not destinations or any(p not in ("youtube","twitch") for p in destinations):
            raise HTTPException(400,"Select YouTube, Twitch or both")
        if item.account_ids is not None:
            for platform in destinations:
                provider=accounts.provider(platform)
                with provider.LOCK:
                    actual=accounts.identity(platform,provider.load())
                    if not actual or item.account_ids.get(platform)!=actual:
                        raise HTTPException(409,"Destination account changed. Refresh and select the correct channel again.")
        if supervisor.tasks:
            raise HTTPException(409,"Stop existing destination workers first")
        if "twitch" in destinations and not connections.get("twitch")["key"]:
            raise HTTPException(409,"Configure Twitch stream key first")
        if "youtube" in destinations and not re.fullmatch(r"[A-Za-z0-9_-]{11}",item.video_id):
            raise HTTPException(400,"Select an exact YouTube broadcast first")
        if len(item.extra_youtube)>1 or (item.extra_youtube and "youtube" not in destinations):
            raise HTTPException(400,"Select primary YouTube and at most one additional YouTube channel")
        if item.extra_youtube and not item.account_ids:
            raise HTTPException(409,"Explicit account identity required for multiple outputs")
        managed_extra=[]
        managed_event=item.video_id if "youtube" in destinations else None
        managed_destinations=destinations
        managed_error=None
        managed_phase='preparing'
        persist_managed()
        try:
            if "youtube" in destinations:
                stream_id=item.stream_id or await asyncio.to_thread(automatic_stream,item.video_id,connections.get("youtube")["key"])
                credentials=await asyncio.to_thread(route_credentials,item.video_id,stream_id)
                managed_stream_id=credentials["stream_id"]
                managed_details=credentials["event"]
                persist_managed()
                # Do not start the encoder until OBS arrives and binding is revalidated.
            for target in item.extra_youtube:
                row=await asyncio.to_thread(multi_outputs.prepare,target,item.account_ids['youtube'])
                managed_extra.append(row)
                persist_managed()
            managed_phase='armed'
            persist_managed()
        except BaseException as exc:
            managed_phase='blocked'
            managed_error=str(exc.detail) if isinstance(exc,HTTPException) else "Preparation failed. Stop OBS and clear session before retrying."
            persist_managed()
            raise
        return {"prepared":True,"video_id":managed_event,"event":managed_details}

@app.post("/api/youtube/managed/live",dependencies=[Depends(mutation)])
async def managed_live():
    raise HTTPException(409,"Start streaming in OBS; prepared destinations activate automatically.")

@app.post("/api/youtube/managed/end",dependencies=[Depends(mutation)])
async def managed_end():
    if source_state["ready"] or not source_state["known"]:
        raise HTTPException(409,"Stop streaming in OBS first.")
    await automatic_end()
    if managed_error: raise HTTPException(409,managed_error)
    return {"state":"Ended"}

@app.post("/api/youtube/managed/clear",dependencies=[Depends(mutation)])
async def managed_clear():
    global managed_event, managed_destinations
    async with managed_lock:
        if source_state["ready"] or not source_state["known"]:
            raise HTTPException(409,"Stop OBS first")
        for row in managed_extra:
            event=await asyncio.to_thread(multi_outputs.finish,row,False)
            if event["state"] in ("live","testing","liveStarting","testStarting"):
                raise HTTPException(409,"End the additional YouTube event before clearing")
        if managed_event:
            def check():
                with LOCK:
                    try: return summary(owned(managed_event))
                    except HTTPException as exc:
                        if exc.status_code==404: return {"state":"missing"}
                        raise
            item=await asyncio.to_thread(check)
            if item["state"] in ("live","testing","liveStarting","testStarting"):
                raise HTTPException(409,"End the broadcast in Studio or use End broadcast")
            await supervisor.stop("youtube")
            managed_event=None
        for p in list(supervisor.tasks): await supervisor.stop(p)
        await multi_outputs.stop_observers()
        clear_managed_state()
        return {"cleared":True}


@app.post("/api/chat/dock/rotate",dependencies=[Depends(mutation)])
def rotate_chat_dock():
    token=dock.rotate()
    return JSONResponse({"url":"https://stream.bootneckhosting.com/chat/dock#"+token},headers=dock.HEADERS)

@app.post("/api/chat/dock/revoke",dependencies=[Depends(mutation)])
def revoke_chat_dock():
    dock.revoke()
    return JSONResponse({"revoked":True},headers=dock.HEADERS)

@app.get("/chat/dock",response_class=HTMLResponse)
def dock_shell():
    return HTMLResponse(Path(__file__).with_name("chat.html").read_text(),headers=dock.HEADERS)

@app.get("/api/chat/dock")
async def dock_messages(request:Request):
    token=request.headers.get("x-chat-token")
    write=request.headers.get("x-chat-mode")=="write"
    dock.check(token,write=write)
    data=chat_reader.read()
    data["messages"]=[{k:v for k,v in m.items() if k!="author_id"} for m in data["messages"]]
    return JSONResponse(data,headers=dock.HEADERS)


@app.post("/api/chat/dock/write/rotate",dependencies=[Depends(mutation)])
def rotate_write_dock():
    token=dock.rotate(write=True)
    return JSONResponse({"url":"https://stream.bootneckhosting.com/chat/dock#write:"+token},headers=dock.HEADERS)

@app.post("/api/chat/dock/write/revoke",dependencies=[Depends(mutation)])
def revoke_write_dock():
    dock.revoke(write=True)
    return JSONResponse({"revoked":True},headers=dock.HEADERS)

@app.post("/api/chat/dock/send")
def dock_send(item:platform_actions.ChatMessage,request:Request):
    if request.headers.get("x-bootneck-action")!="1": raise HTTPException(403,"Missing action header")
    dock.check(request.headers.get("x-chat-token"),write=True)
    return JSONResponse(platform_actions.send(item),headers=dock.HEADERS)
