"""Bounded durable activity log for the private unified chat."""
import sqlite3,threading,time,hashlib,secrets,json
from pathlib import Path
from contextlib import contextmanager, closing
from datetime import datetime, timezone
from fastapi import APIRouter,Depends,HTTPException,Request
from fastapi.responses import HTMLResponse,JSONResponse
from pydantic import BaseModel,Field
DB=Path("/data/activity-v21.sqlite")
LOCK=threading.RLock()
KINDS={"follow","subscribe","resubscribe","gift_subs","bits","raid","super_chat","super_sticker","member","member_milestone","gift_membership","youtube_subscribe"}
@contextmanager
def db():
    with closing(sqlite3.connect(DB,timeout=5)) as c, c:
        c.execute("CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE, platform TEXT, kind TEXT, name TEXT, detail TEXT, timestamp REAL)")
        if "account_id" not in {row[1] for row in c.execute("PRAGMA table_info(events)")}:c.execute("ALTER TABLE events ADD COLUMN account_id TEXT NOT NULL DEFAULT ''")
        c.execute("CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT)")
        yield c
def emit(event_id,platform,kind,name,detail="",timestamp=None,account_id=""):
    if kind not in KINDS or platform not in ("youtube","twitch") or not event_id:return
    t=time.time() if timestamp is None else timestamp
    if t<time.time()-180 or t>time.time()+60:return
    with LOCK,db() as c:
        c.execute("INSERT OR IGNORE INTO events(event_id,platform,kind,name,detail,timestamp,account_id) VALUES (?,?,?,?,?,?,?)",(str(event_id)[:250],platform,kind,str(name or "Anonymous")[:120],str(detail or "")[:500],t,str(account_id)))
        c.execute("DELETE FROM events WHERE seq <= (SELECT COALESCE(MAX(seq),0)-1000 FROM events)")
def events(after=0):
    with LOCK,db() as c:
        c.row_factory=sqlite3.Row
        return [dict(x) for x in c.execute("SELECT seq,event_id,platform,kind,name,detail,timestamp,account_id FROM events WHERE seq>? ORDER BY seq DESC LIMIT 100",(after,)).fetchall()[::-1]]
def get(key,default):
    with LOCK,db() as c:
        row=c.execute("SELECT value FROM settings WHERE key=?",(key,)).fetchone()
        return json.loads(row[0]) if row else default
def put(key,value):
    with LOCK,db() as c:c.execute("INSERT OR REPLACE INTO settings VALUES (?,?)",(key,json.dumps(value)))
class Settings(BaseModel):
    enabled:list[str]=Field(default_factory=lambda:sorted(KINDS),max_length=20)
def settings():
    return get("settings",Settings().model_dump())
LABELS={"follow":"New follower","subscribe":"New subscriber","resubscribe":"Resubscription","gift_subs":"Gifted subscriptions","bits":"Bits","raid":"Incoming raid","super_chat":"Super Chat","super_sticker":"Super Sticker","member":"New member","member_milestone":"Membership milestone","gift_membership":"Gifted memberships","youtube_subscribe":"New public subscriber"}

def chat_entries(selected=None):
    enabled=set(settings().get("enabled",[]))
    cutoff=time.time()-3600*12
    return [{"id":e["event_id"][3:] if e["event_id"].startswith("yt:") else "activity:"+str(e["seq"]),"platform":e["platform"].capitalize() if e["platform"]=="twitch" else "YouTube","author":e["name"],"text":e["detail"],"time":datetime.fromtimestamp(e["timestamp"],timezone.utc).isoformat(),"badges":[],"account_id":e["account_id"],"activity":LABELS[e["kind"]]} for e in events() if e["kind"] in enabled and e["timestamp"]>=cutoff and (selected is None or (e["account_id"] and (e["account_id"] in selected.get(e["platform"],set()) if isinstance(selected.get(e["platform"]),set) else selected.get(e["platform"])==e["account_id"])))]

def router(authenticate,mutation):
    r=APIRouter()
    @r.get("/api/activity")
    def activity(user=Depends(authenticate)):return {"events":events(),"settings":settings()}
    @r.put("/api/activity/settings",dependencies=[Depends(mutation)])
    def configure(item:Settings):
        if not set(item.enabled)<=KINDS:raise HTTPException(400,"Unknown alert kind")
        put("settings",item.model_dump());return {"saved":True}
    @r.post("/api/activity/test",dependencies=[Depends(mutation)])
    def test():
        from . import twitch,youtube
        aid=twitch.load().get("user_id")
        platform="twitch" if aid else "youtube"
        aid=aid or youtube.load().get("channel",{}).get("id")
        if not aid:raise HTTPException(409,"Connect a channel first")
        emit("test:"+secrets.token_hex(16),platform,"follow" if platform=="twitch" else "youtube_subscribe","Bootneck test","Test notification — not a real event",account_id=aid)
        return {"sent":True}
    return r
