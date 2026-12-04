"""Offline runtime gate. Uses disposable data and fake platform/OBS calls."""
import asyncio, os, tempfile, unittest
from pathlib import Path
from unittest.mock import patch, AsyncMock
from fastapi import HTTPException
from . import main as m, profiles, telemetry, broadcasts, dock, connections
from .streaming import command

class Runtime(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name)
        self.patches=[patch.object(m,"managed_file",self.root/"session.json"),patch.object(profiles,"FILE",self.root/"profiles.json"),patch.object(telemetry,"FILE",self.root/"history.json"),patch.object(dock,"FILE",self.root/"read.sha"),patch.object(dock,"WRITE_FILE",self.root/"write.sha"),patch.object(m,"managed_lock",asyncio.Lock()),patch.object(m,"supervisor",m.Supervisor())]
        for p in self.patches:p.start()
        m.clear_managed_state()
        m.source_state.update(known=True,ready=False)
        self.event={"id":"abcdefghijk","title":"Test event","state":"ready","auto_start":True}
        self.cred={"url":"rtmps://x.rtmps.youtube.com:443/live2","key":"fake-key","stream_id":"test-stream","event":self.event}
    async def asyncTearDown(self):
        await m.supervisor.close()
        m.clear_managed_state()
        for p in reversed(self.patches):p.stop()
        self.tmp.cleanup()
    async def test_youtube_only_automatic_lifecycle(self):
        with patch.object(m,"automatic_stream",return_value="test-stream"),patch.object(m,"route_credentials",return_value=self.cred),patch.object(m.connections,"get",return_value={"key":"fake","bitrate":6000,"url":"rtmp://example.invalid/app"}),patch.object(m,"read_source",return_value={"ready":True}),patch.object(m.supervisor,"start",new_callable=AsyncMock) as start,patch.object(m,"activation_state",return_value={**self.event,"state":"live"}),patch.object(m,"owned",return_value={"id":"abcdefghijk","snippet":{"title":"Test event"},"status":{"lifeCycleStatus":"live"}}),patch.object(m,"transition",return_value={**self.event,"state":"complete"}):
            await m.prepare_managed(m.ManagedSelection(video_id="abcdefghijk",destinations=["youtube"]))
            self.assertEqual(m.managed_phase,"armed")
            start.assert_not_awaited()
            await m.automatic_begin()
            self.assertEqual(m.managed_phase,"waiting_youtube")
            await m.automatic_check()
            self.assertEqual(m.managed_phase,"live")
            self.assertEqual([x.args[0] for x in start.await_args_list],["youtube"])
            await m.automatic_end()
            self.assertIsNone(m.managed_destinations)
    async def test_both_wait_for_youtube(self):
        with patch.object(m,"automatic_stream",return_value="test-stream"),patch.object(m,"route_credentials",return_value=self.cred),patch.object(m.connections,"get",return_value={"key":"fake","bitrate":6000,"url":"rtmp://example.invalid/app"}),patch.object(m,"read_source",return_value={"ready":True}),patch.object(m.supervisor,"start",new_callable=AsyncMock) as start,patch.object(m,"activation_state",return_value=self.event) as activation:
            await m.prepare_managed(m.ManagedSelection(video_id="abcdefghijk",destinations=["youtube","twitch"]))
            await m.automatic_begin();await m.automatic_check()
            self.assertEqual([x.args[0] for x in start.await_args_list],["youtube"])
            activation.return_value={**self.event,"state":"live"}
            m.managed_next_check=0
            await m.automatic_check()
            self.assertEqual([x.args[0] for x in start.await_args_list],["youtube","twitch"])
    async def test_twitch_only(self):
        with patch.object(m.connections,"get",return_value={"key":"fake","bitrate":6000,"url":"rtmp://example.invalid/app"}),patch.object(m.supervisor,"start",new_callable=AsyncMock) as start:
            await m.prepare_managed(m.ManagedSelection(video_id="",destinations=["twitch"]))
            await m.automatic_begin()
            self.assertEqual(m.managed_phase,"live")
            self.assertEqual(start.await_args.args[0],"twitch")
            await m.automatic_end()
            self.assertIsNone(m.managed_destinations)
    async def test_failed_binding_never_starts_worker(self):
        with patch.object(m,"automatic_stream",return_value="test-stream"),patch.object(m.connections,"get",return_value={"key":"fake"}),patch.object(m,"route_credentials",side_effect=HTTPException(409,"Conflict")),patch.object(m.supervisor,"start",new_callable=AsyncMock) as start:
            with self.assertRaises(HTTPException):
                await m.prepare_managed(m.ManagedSelection(video_id="abcdefghijk",destinations=["youtube"]))
            await m.automatic_begin();start.assert_not_awaited()
            self.assertEqual(m.managed_phase,"blocked")
            with patch.object(m,"owned",side_effect=HTTPException(404,"Missing")):
                await m.managed_clear()
            self.assertIsNone(m.managed_destinations)
    async def test_restore_is_blocked(self):
        m.managed_event="abcdefghijk";m.managed_destinations=["youtube"];m.persist_managed()
        m.restore_managed()
        self.assertEqual(m.managed_phase,"blocked")
    async def test_dock_scopes(self):
        read=dock.rotate();write=dock.rotate(write=True)
        dock.check(read);dock.check(write,write=True)
        with self.assertRaises(HTTPException):dock.check(read,write=True)
        dock.revoke(write=True);dock.check(read)
    async def test_profile_and_history(self):
        p=profiles.Profile(name="Private",destinations=["youtube"])
        profiles.save({"private":p.model_dump()});self.assertEqual(profiles.load()["private"]["visibility"],"private")
        mon=telemetry.Monitor()
        mon.sample({"known":True,"ready":True,"bitrate_kbps":24000},{"event":self.event,"destinations":["youtube"]},{})
        mon.sample({"known":True,"ready":False},{},{})
        self.assertEqual(mon.history[0]["average_kbps"],24000)
        other=telemetry.Monitor();other.load();self.assertEqual(len(other.history),1)
    async def test_default_ingest_and_encoding(self):
        streams=[{"id":"vertical","snippet":{"title":"Vertical Stream Key"}},{"id":"default","snippet":{"title":"Default stream key"}}]
        self.assertEqual(broadcasts.choose_stream({},streams),"default")
        self.assertIn("copy",command("youtube","1440p","rtmps://example.invalid/app","fake"))
        self.assertIn("scale=1920:1080",command("twitch","1080p","rtmp://example.invalid/app","fake"))
    async def test_route_conflict(self):
        other={"id":"other","snippet":{"title":"Other event"},"contentDetails":{"boundStreamId":"test-stream","enableAutoStart":True}}
        with patch.object(broadcasts,"api",return_value={"items":[other]}):
            with self.assertRaises(HTTPException):broadcasts.verify_competitors("abcdefghijk","test-stream")

class AudienceTests(unittest.TestCase):
    def test_missing_count_is_not_zero(self):
        from .viewer_stats import count
        self.assertIsNone(count(None))
        self.assertEqual(count("0"),0)
        self.assertEqual(count("42"),42)
    def test_youtube_counts(self):
        from . import viewer_stats as v
        event={"id":"abcdefghijk","snippet":{"channelId":"channel"},"status":{"lifeCycleStatus":"live"}}
        video={"snippet":{"channelId":"channel"},"statistics":{"viewCount":"123"},"liveStreamingDetails":{"concurrentViewers":"7"}}
        with patch.object(v.youtube,"load",return_value={"channel":{"id":"channel"}}),patch.object(v,"api",side_effect=[{"items":[event]},{"items":[video]}]):
            result=v.youtube_stats("abcdefghijk")
        self.assertEqual(result["viewers"],7)
        self.assertEqual(result["views"],123)

class ChatStatusTests(unittest.TestCase):
    def test_short_renewal_keeps_status_stable(self):
        from .livechat import Chat
        chat=Chat()
        chat.healthy("streaming")
        chat.connecting()
        self.assertTrue(chat.display_status().startswith("Connected"))
        chat.reconnecting_since-=21
        self.assertEqual(chat.display_status(),"Reconnecting chat")
        chat.healthy("polling fallback")
        self.assertEqual(chat.display_status(),"Connected · polling fallback")
    def test_initial_connection_not_marked_healthy(self):
        from .livechat import Chat
        chat=Chat()
        chat.connecting()
        self.assertEqual(chat.display_status(),"Connecting chat")

if __name__=="__main__":unittest.main(verbosity=2)
