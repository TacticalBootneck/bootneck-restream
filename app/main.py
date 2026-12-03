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
    task = asyncio.create_task(watch_source())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await supervisor.close()

app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

def authenticate(credentials: HTTPBasicCredentials = Depends(security)):
    valid_user = secrets.compare_digest(credentials.username.encode(), os.getenv("ADMIN_USER", "admin").encode())
    valid_password = secrets.compare_digest(credentials.password.encode(), os.getenv("ADMIN_PASSWORD", "").encode())
    if not (valid_user and valid_password):
        raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Basic"})
    return credentials.username

def mutation(request: Request, user=Depends(authenticate)):
    if request.headers.get("x-bootneck-action") != "1":
        raise HTTPException(403, "Missing action header")

from .youtube import router as youtube_router
app.include_router(youtube_router(authenticate, mutation))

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
    key: str = ""
    url: str
    auto: bool = False
    bitrate: int = 6000
    clear: bool = False

@app.get("/api/connections")
def connection_list(user=Depends(authenticate)):
    return {p: {k:v for k,v in connections.get(p).items() if k!="key"} | {"configured":bool(connections.get(p)["key"])} for p in PLATFORMS}

@app.post("/api/connections/{platform}", dependencies=[Depends(mutation)])
async def update_connection(platform: str, item: Connection):
    if platform not in PLATFORMS: raise HTTPException(404)
    if platform in supervisor.tasks and not supervisor.tasks[platform].done():
        raise HTTPException(409,"Stop destination before editing")
    allowed={"youtube":{"rtmps://a.rtmps.youtube.com:443/live2","rtmps://b.rtmps.youtube.com:443/live2"},"twitch":{"rtmp://live.twitch.tv/app","rtmps://live.twitch.tv/app"},"kick":{connections.URLS["kick"]}}
    if item.url not in allowed[platform]: raise HTTPException(400,"Unsupported ingest endpoint")
    import re
    key="" if item.clear else (item.key or connections.get(platform)["key"])
    if key and (len(key)>512 or not re.fullmatch(r"[A-Za-z0-9_./=-]+",key)):
        raise HTTPException(400,"Invalid stream key format")
    if item.auto and not key: raise HTTPException(400,"Configure a stream key first")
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

async def watch_source():
    previous=None
    previous_bytes=None
    previous_time=None
    auto_workers=set()
    while True:
        data=await asyncio.to_thread(read_source)
        ready=None if data is None else bool(data.get("ready"))
        now=time.monotonic()
        count=data.get("bytesReceived") if ready else None
        bitrate=round((count-previous_bytes)*8/(now-previous_time)/1000) if isinstance(count,int) and isinstance(previous_bytes,int) and count>=previous_bytes and previous_time is not None and now>previous_time else None
        previous_bytes,previous_time=count,now
        source_state.update(ready=bool(ready),known=ready is not None,bitrate_kbps=bitrate,tracks=data.get("tracks",[]) if ready else [],ready_time=data.get("readyTime") if ready else None)
        if ready is not None:
            if previous is False and ready:
                for p in PLATFORMS:
                    try:
                        cfg=connections.get(p)
                        if cfg["auto"] and cfg["key"]:
                            await supervisor.start(p,"1440p" if p=="youtube" else "1080p",cfg["bitrate"],cfg)
                            auto_workers.add(p)
                    except (ValueError,OSError):
                        if p not in supervisor.tasks: supervisor.states[p]={"state":"Auto-start blocked"}
            if previous is True and not ready:
                for p in list(supervisor.tasks): await supervisor.stop(p)
                auto_workers.clear()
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
