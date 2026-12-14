"""Single ingest; independent passthrough and explicitly enabled CPU transcode workers."""
import asyncio
import os
import re
from urllib.parse import urlsplit

PLATFORMS = ("youtube", "twitch", "kick")

def command(platform: str, quality: str, url: str, key: str, bitrate: int = 6000) -> list[str]:
    if platform not in PLATFORMS:
        raise ValueError("Unknown platform")
    if quality not in ("1080p", "1440p") or (quality == "1440p" and platform != "youtube"):
        raise ValueError("Unsupported source selection")
    parsed = urlsplit(url)
    if parsed.scheme not in ("rtmp", "rtmps") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("Invalid ingest URL")
    if not re.fullmatch(r"[A-Za-z0-9_./=-]+", key):
        raise ValueError("Missing or invalid stream key")
    if not 1000 <= bitrate <= (8000 if platform == "kick" else 6000) and platform != "youtube":
        raise ValueError("Invalid output bitrate")
    encoding = ["-c", "copy"] if platform == "youtube" else ["-vf", "scale=1920:1080", "-r", "60", "-c:v", "libx264", "-preset", "veryfast", "-threads", "4", "-pix_fmt", "yuv420p", "-b:v", f"{bitrate}k", "-minrate", f"{bitrate}k", "-x264-params", "nal-hrd=cbr", "-maxrate", f"{bitrate}k", "-bufsize", f"{bitrate*2}k", "-g", "120", "-c:a", "aac", "-b:a", "160k"]
    return ["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
            "-rw_timeout", "10000000",
            "-i", "rtmp://media:1935/live", "-map", "0:v:0", "-map", "0:a:0",
            *encoding, "-f", "flv", "-rw_timeout", "10000000",
            url.rstrip("/") + "/" + key]

class Supervisor:
    def __init__(self):
        self.tasks = {}
        self.states = {}
        self.lock = asyncio.Lock()

    async def start(self, platform, quality, bitrate=6000, credentials=None, worker_id=None, retry_guard=None):
        worker_id=worker_id or platform
        if platform != "youtube" and os.getenv("ALLOW_CPU_TRANSCODE") != "1":
            raise ValueError("CPU transcoding disabled until server benchmark passes")
        credentials = credentials or {"url":os.getenv(platform.upper()+"_URL", ""), "key":os.getenv(platform.upper()+"_KEY", "")}
        args = command(platform, quality, credentials["url"], credentials["key"], bitrate)
        async with self.lock:
            if platform != "youtube" and any(p != "youtube" and not p.startswith("youtube:") and not t.done() for p,t in self.tasks.items()):
                raise ValueError("Only one CPU encoding worker allowed pending benchmark")
            if worker_id in self.tasks and not self.tasks[worker_id].done():
                raise ValueError("Destination already running")
            self.states[worker_id] = {"state": "waiting", "source": quality}
            self.tasks[worker_id] = asyncio.create_task(self.run(worker_id, quality, args,retry_guard))

    async def run(self, platform, quality, args,retry_guard=None):
        delay = 2
        try:
            while True:
                proc = None
                try:
                    if retry_guard is not None:
                        try: await asyncio.to_thread(retry_guard)
                        except Exception:
                            self.states[platform]={"state":"retry blocked — route not verified","source":quality}
                            await asyncio.sleep(15)
                            continue
                    self.states[platform] = {"state": "connecting", "source": quality}
                    proc = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                    self.states[platform] = {"state": "worker running (not confirmed live)", "source": quality}
                    await proc.wait()
                except OSError:
                    self.states[platform] = {"state": "worker launch failed", "source": quality}
                finally:
                    if proc is not None and proc.returncode is None:
                        proc.terminate()
                        try:
                            await asyncio.wait_for(proc.wait(), 5)
                        except asyncio.TimeoutError:
                            proc.kill()
                            await proc.wait()
                self.states[platform] = {"state": "retrying", "source": quality}
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
        finally:
            self.states[platform] = {"state": "stopped", "source": quality}

    async def stop(self, platform):
        async with self.lock:
            task = self.tasks.pop(platform, None)
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self.states[platform] = {"state": "stopped"}

    async def close(self):
        for platform in list(self.tasks):
            await self.stop(platform)
