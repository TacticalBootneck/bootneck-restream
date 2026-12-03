import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel
from .streaming import Supervisor, PLATFORMS

supervisor = Supervisor()
security = HTTPBasic()
@asynccontextmanager
async def lifespan(app):
    if len(os.getenv("ADMIN_PASSWORD", "")) < 16:
        raise RuntimeError("ADMIN_PASSWORD must contain at least 16 characters")
    yield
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

class Selection(BaseModel):
    quality: str = "1440p"
    bitrate: int = 6000

@app.get("/", response_class=HTMLResponse)
def index(user=Depends(authenticate)):
    return Path(__file__).with_name("index.html").read_text()

@app.get("/api/status")
def status(user=Depends(authenticate)):
    return {p: {**supervisor.states.get(p, {"state": "stopped"}),
                "configured": bool(os.getenv(p.upper()+"_KEY") and os.getenv(p.upper()+"_URL"))} for p in PLATFORMS}

@app.post("/api/start/{platform}", dependencies=[Depends(mutation)])
async def start(platform: str, selection: Selection):
    try:
        await supervisor.start(platform, selection.quality, selection.bitrate)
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
