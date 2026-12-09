"""Persistent opaque sessions, stored as hashes; credentials remain in environment."""
import os,time,secrets,hashlib,hmac,sqlite3,threading
from pathlib import Path
from contextlib import contextmanager, closing
from fastapi import APIRouter,Request,HTTPException
from fastapi.responses import HTMLResponse,RedirectResponse
from pydantic import BaseModel,Field
DB=Path("/data/sessions-v21.sqlite")
COOKIE="bootneck_session"
LOCK=threading.RLock()
attempts=[]
def digest(token): return hashlib.sha256(token.encode()).hexdigest()
def epoch():
    return hmac.new(os.environ.get("ADMIN_PASSWORD","").encode(),os.environ.get("ADMIN_USER","admin").encode(),hashlib.sha256).hexdigest()
@contextmanager
def connect():
    with closing(sqlite3.connect(DB,timeout=5)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS sessions (token TEXT PRIMARY KEY, epoch TEXT NOT NULL, created INTEGER NOT NULL)")
        yield db
def issue():
    token=secrets.token_urlsafe(48)
    with LOCK,connect() as db:
        db.execute("DELETE FROM sessions WHERE epoch != ?",(epoch(),))
        db.execute("INSERT INTO sessions VALUES (?,?,?)",(digest(token),epoch(),int(time.time())))
    return token
def valid(token):
    if not token or len(token)>128:return False
    with LOCK,connect() as db:
        row=db.execute("SELECT epoch FROM sessions WHERE token=?",(digest(token),)).fetchone()
    return bool(row and hmac.compare_digest(row[0],epoch()))
def revoke(token):
    if token and len(token)<=128:
        with LOCK,connect() as db: db.execute("DELETE FROM sessions WHERE token=?",(digest(token),))
def authenticate(request:Request):
    if valid(request.cookies.get(COOKIE)):return os.getenv("ADMIN_USER","admin")
    raise HTTPException(401,"Login required")
class Login(BaseModel):
    username:str=Field(max_length=128)
    password:str=Field(max_length=1024)
def router(mutation):
    r=APIRouter()
    @r.get("/login",response_class=HTMLResponse)
    def page(request:Request):
        if valid(request.cookies.get(COOKIE)):return RedirectResponse("/",303)
        return HTMLResponse(Path(__file__).with_name("login.html").read_text(),headers={"Cache-Control":"no-store"})
    @r.post("/api/login")
    def login(item:Login,request:Request):
        if request.headers.get("x-bootneck-action")!="1":raise HTTPException(403,"Missing action header")
        with LOCK:
            now=time.monotonic()
            attempts[:]=[t for t in attempts if now-t<60]
            if len(attempts)>=8:raise HTTPException(429,"Too many failed attempts; retry in one minute")
            good=bool(os.getenv("ADMIN_PASSWORD")) and hmac.compare_digest(item.username.encode(),os.getenv("ADMIN_USER","admin").encode()) & hmac.compare_digest(item.password.encode(),os.getenv("ADMIN_PASSWORD","").encode())
            if not good:
                attempts.append(now)
                raise HTTPException(401,"Invalid credentials")
            attempts.clear()
            revoke(request.cookies.get(COOKIE))
            token=issue()
        response=RedirectResponse("/",303)
        response.set_cookie(COOKIE,token,max_age=400*86400,secure=True,httponly=True,samesite="lax",path="/")
        response.headers["Cache-Control"]="no-store"
        return response
    @r.post("/api/logout",dependencies=[])
    def logout(request:Request):
        if request.headers.get("x-bootneck-action")!="1":raise HTTPException(403,"Missing action header")
        revoke(request.cookies.get(COOKIE))
        response=RedirectResponse("/login",303)
        response.delete_cookie(COOKIE,path="/",secure=True,httponly=True,samesite="lax")
        return response
    return r
