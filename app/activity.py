"""Bounded durable activity log; public overlay uses a separate revocable capability."""
import sqlite3,threading,time,hashlib,secrets,json
from pathlib import Path
from fastapi import APIRouter,Depends,HTTPException,Request
from fastapi.responses import HTMLResponse,JSONResponse
from pydantic import BaseModel,Field
DB=Path("/data/activity-v21.sqlite")
LOCK=threading.RLock()
KINDS={"follow","subscribe","resubscribe","gift_subs","bits","raid","super_chat","super_sticker","member","member_milestone","gift_membership","youtube_subscribe"}
def db():
    c=sqlite3.connect(DB,timeout=5)
    c.execute("CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE, platform TEXT, kind TEXT, name TEXT, detail TEXT, timestamp REAL)")
    c.execute("CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT)")
    return c
def emit(event_id,platform,kind,name,detail="",timestamp=None):
    if kind not in KINDS or platform not in ("youtube","twitch") or not event_id:return
    t=time.time() if timestamp is None else timestamp
    if t<time.time()-180 or t>time.time()+60:return
    with LOCK,db() as c:
        c.execute("INSERT OR IGNORE INTO events(event_id,platform,kind,name,detail,timestamp) VALUES (?,?,?,?,?,?)",(str(event_id)[:250],platform,kind,str(name or "Anonymous")[:120],str(detail or "")[:500],t))
        c.execute("DELETE FROM events WHERE seq <= (SELECT COALESCE(MAX(seq),0)-1000 FROM events)")
def events(after=0):
    with LOCK,db() as c:
        c.row_factory=sqlite3.Row
        return [dict(x) for x in c.execute("SELECT seq,platform,kind,name,detail,timestamp FROM events WHERE seq>? ORDER BY seq DESC LIMIT 100",(after,)).fetchall()[::-1]]
def get(key,default):
    with LOCK,db() as c:
        row=c.execute("SELECT value FROM settings WHERE key=?",(key,)).fetchone()
        return json.loads(row[0]) if row else default
def put(key,value):
    with LOCK,db() as c:c.execute("INSERT OR REPLACE INTO settings VALUES (?,?)",(key,json.dumps(value)))
def check(token):
    expected=get("overlay_hash","")
    if not token or len(token)>128 or not expected or not secrets.compare_digest(expected,hashlib.sha256(token.encode()).hexdigest()):
        raise HTTPException(401,"Invalid alert link")
class Settings(BaseModel):
    enabled:list[str]=Field(default_factory=lambda:sorted(KINDS),max_length=20)
    duration:int=Field(default=5,ge=2,le=15)
    volume:int=Field(default=30,ge=0,le=100)
def settings():
    return get("settings",Settings().model_dump())
def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/activity")
    def activity(user=Depends(authenticate)):return {"events":events(),"settings":settings()}
    @r.put("/api/activity/settings",dependencies=[Depends(mutation)])
    def configure(item:Settings):
        if not set(item.enabled)<=KINDS:raise HTTPException(400,"Unknown alert kind")
        put("settings",item.model_dump());return {"saved":True}
    @r.post("/api/activity/link",dependencies=[Depends(mutation)])
    def link():
        token=secrets.token_urlsafe(32);put("overlay_hash",hashlib.sha256(token.encode()).hexdigest())
        return {"url":"https://stream.bootneckhosting.com/alerts/overlay#"+token}
    @r.post("/api/activity/revoke",dependencies=[Depends(mutation)])
    def revoke():put("overlay_hash","");return {"revoked":True}
    @r.post("/api/activity/test",dependencies=[Depends(mutation)])
    def test():
        emit("test:"+secrets.token_hex(16),"twitch","follow","Bootneck test","Test alert")
        return {"sent":True}
    @r.get("/alerts/overlay",response_class=HTMLResponse)
    def overlay():return HTMLResponse(Path(__file__).with_name("overlay.html").read_text(),headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer"})
    @r.get("/api/alerts/overlay")
    def overlay_events(request:Request,after:int=0,initial:bool=False):
        check(request.headers.get("x-alert-token"))
        rows=events(after)
        return JSONResponse({"events":[] if initial else rows,"cursor":rows[-1]["seq"] if rows else after,"settings":settings()},headers={"Cache-Control":"no-store"})
    return r
