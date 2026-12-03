"""Independent supervised passthrough workers. No automatic transcoding."""
import asyncio
import os
import re
from urllib.parse import urlsplit

PLATFORMS = ("youtube", "twitch", "kick")

def command(platform: str, quality: str, url: str, key: str) -> list[str]:
    if platform not in PLATFORMS:
        raise ValueError("Unknown platform")
    if quality not in ("1080p", "1440p") or (quality == "1440p" and platform != "youtube"):
        raise ValueError("Unsupported source selection")
    parsed = urlsplit(url)
    if parsed.scheme not in ("rtmp", "rtmps") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("Invalid ingest URL")
    if not re.fullmatch(r"[A-Za-z0-9_./=-]+", key):
        raise ValueError("Missing or invalid stream key")
    source = "qhd" if quality == "1440p" else "hd"
    return ["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
            "-rtsp_transport", "tcp", "-rw_timeout", "10000000",
            "-i", f"rtsp://media:8554/{source}", "-map", "0:v:0", "-map", "0:a:0",
            "-c", "copy", "-f", "flv", "-rw_timeout", "10000000",
            url.rstrip("/") + "/" + key]

class Supervisor:
    def __init__(self):
        self.tasks = {}
        self.states = {}
        self.lock = asyncio.Lock()

    async def start(self, platform, quality):
        args = command(platform, quality, os.getenv(platform.upper()+"_URL", ""),
                       os.getenv(platform.upper()+"_KEY", ""))
        async with self.lock:
            if platform in self.tasks and not self.tasks[platform].done():
                raise ValueError("Destination already running")
            self.states[platform] = {"state": "waiting", "source": quality}
            self.tasks[platform] = asyncio.create_task(self.run(platform, quality, args))

    async def run(self, platform, quality, args):
        delay = 2
        try:
            while True:
                proc = None
                try:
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
