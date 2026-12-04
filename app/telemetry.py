"""Bounded stream telemetry and history. No stream keys or chat content retained."""
import json, os, time, tempfile, asyncio
from collections import deque
from pathlib import Path
from datetime import datetime,timezone
FILE=Path("/data/broadcast-history-v2.json")
def now(): return datetime.now(timezone.utc).isoformat()
def number(path):
    try: return int(Path(path).read_text().strip())
    except (OSError,ValueError): return None
def cpu_usage():
    try: return int(next(x.split()[1] for x in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines() if x.startswith("usage_usec ")))
    except (OSError,ValueError,StopIteration): return None
class Monitor:
    def __init__(self):
        self.samples=deque(maxlen=720); self.active=None; self.history=[]; self.last_cpu=None; self.last_at=None; self.last_sample={}; self.last_error=None
    def load(self):
        try: self.history=json.loads(FILE.read_text())[-100:]
        except (OSError,ValueError,TypeError): self.history=[]
    def save(self):
        fd,name=tempfile.mkstemp(dir=FILE.parent)
        try:
            with os.fdopen(fd,"w") as f: json.dump(self.history[-100:],f)
            os.replace(name,FILE)
        finally:
            if os.path.exists(name): os.unlink(name)
    def sample(self,source,session,workers):
        t=time.monotonic(); u=cpu_usage(); cpu=None
        if u is not None and self.last_cpu is not None and self.last_at is not None and t>self.last_at:
            cpu=round(max(0,(u-self.last_cpu)/1e6/(t-self.last_at)*100),1)
        self.last_at=t; self.last_cpu=u
        mem=number("/sys/fs/cgroup/memory.current")
        sample={"time":now(),"bitrate_kbps":source.get("bitrate_kbps"),"cpu_core_pct":cpu,"memory_mib":round(mem/1048576,1) if mem is not None else None,"input_ready":source.get("ready"),"input_known":source.get("known"),"workers":{p:s.get("state","stopped") for p,s in workers.items()}}
        self.samples.append(sample); self.last_sample=sample
        if source.get("known") and source.get("ready"):
            if self.active is None:
                self.active={"start":sample["time"],"title":(session.get("event") or {}).get("title") or "OBS session","video_id":session.get("video_id"),"destinations":session.get("destinations") or [],"samples":0,"sum_kbps":0,"peak_kbps":0,"retry_transitions":0,"previous_workers":{},"errors":[]}
            a=self.active
            rate=sample["bitrate_kbps"]
            if isinstance(rate,(int,float)):
                a["samples"]+=1; a["sum_kbps"]+=rate; a["peak_kbps"]=max(a["peak_kbps"],rate)
            for p,s in sample["workers"].items():
                if s=="retrying" and a["previous_workers"].get(p)!=s: a["retry_transitions"]+=1
            a["previous_workers"]=sample["workers"]
            error=session.get("error")
            if error and error not in a["errors"] and len(a["errors"])<20: a["errors"].append(error)
        elif source.get("known") and self.active:
            a=self.active; self.active=None
            a["end"]=sample["time"]; a["average_kbps"]=round(a["sum_kbps"]/a["samples"]) if a["samples"] else None
            for k in ("sum_kbps","previous_workers"): a.pop(k,None)
            self.history=(self.history+[a])[-100:]
            self.save()
    async def worker(self,source_fn,session_fn,workers_fn):
        self.load()
        while True:
            try:
                self.sample(source_fn(),session_fn(),workers_fn())
                self.last_error=None
            except Exception:
                self.last_error="Telemetry sample or history write failed"
            await asyncio.sleep(5)
    def snapshot(self):
        return {"latest":self.last_sample,"samples":list(self.samples),"history":self.history[-30:],"active":self.active,"error":self.last_error}
monitor=Monitor()
