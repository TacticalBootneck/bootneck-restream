"""Read-only dock capability; token is stored as a SHA-256 digest."""
import hashlib
import os
import secrets
import tempfile
from pathlib import Path
from fastapi import HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

FILE=Path("/data/chat-dock.sha256")
WRITE_FILE=Path("/data/chat-dock-write.sha256")

def rotate(write=False):
    target=WRITE_FILE if write else FILE
    token=secrets.token_urlsafe(32)
    fd,name=tempfile.mkstemp(dir=FILE.parent)
    try:
        with os.fdopen(fd,"w") as out:
            out.write(hashlib.sha256(token.encode()).hexdigest())
        os.replace(name,target)
    finally:
        if os.path.exists(name): os.unlink(name)
    return token

def revoke(write=False):
    (WRITE_FILE if write else FILE).unlink(missing_ok=True)

def check(token,write=False):
    if not token or len(token)>128:
        raise HTTPException(401,"Invalid or revoked chat dock access")
    try:
        expected=(WRITE_FILE if write else FILE).read_text().strip()
    except FileNotFoundError:
        raise HTTPException(401,"Chat dock access not configured")
    if not secrets.compare_digest(expected,hashlib.sha256(token.encode()).hexdigest()):
        raise HTTPException(401,"Invalid or revoked chat dock access")

HEADERS={"Cache-Control":"no-store","Referrer-Policy":"no-referrer","X-Content-Type-Options":"nosniff","X-Frame-Options":"SAMEORIGIN"}
