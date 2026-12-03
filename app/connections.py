"""Encrypted destination settings. Secrets never returned by status endpoints."""
import os, json, tempfile
from pathlib import Path
from cryptography.fernet import Fernet
from .streaming import PLATFORMS
ROOT=Path("/data")
URLS={"youtube":"rtmps://a.rtmps.youtube.com:443/live2","twitch":"rtmp://live.twitch.tv/app","kick":"rtmps://fa723fc1b171.global-contribute.live-video.net:443/app"}
def cipher():
    p=ROOT/"credential.key"
    if not p.exists():
        try:
            with os.fdopen(os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"wb") as f:
                f.write(Fernet.generate_key())
        except FileExistsError:
            pass
    return Fernet(p.read_bytes())
def load():
    p=ROOT/"connections.enc"
    return json.loads(cipher().decrypt(p.read_bytes())) if p.exists() else {}
def save(data):
    payload=cipher().encrypt(json.dumps(data).encode())
    fd,name=tempfile.mkstemp(dir=ROOT)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(payload)
        os.replace(name,ROOT/"connections.enc")
    finally:
        if os.path.exists(name): os.unlink(name)
def get(platform):
    item=load().get(platform,{})
    return {"key":item.get("key",os.getenv(platform.upper()+"_KEY","")),
            "url":item.get("url",os.getenv(platform.upper()+"_URL") or (URLS[platform] if platform!="kick" else "")),
            "auto":item.get("auto",False),"bitrate":item.get("bitrate",8000 if platform=="kick" else 6000)}
