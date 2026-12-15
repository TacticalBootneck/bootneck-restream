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

class V21Tests(unittest.TestCase):
    def setUp(self):
        from . import sessions,activity
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        for p in (patch.object(sessions,"DB",Path(self.tmp.name)/"sessions.sqlite"),patch.object(activity,"DB",Path(self.tmp.name)/"activity.sqlite"),patch.dict(os.environ,{"ADMIN_USER":"test","ADMIN_PASSWORD":"disposable-test-password"})):
            p.start();self.addCleanup(p.stop)
        sessions.attempts.clear()
    def test_persistent_session_and_revocation(self):
        from . import sessions
        token=sessions.issue()
        self.assertTrue(sessions.valid(token))
        with sessions.connect() as db:
            self.assertEqual(db.execute("SELECT token FROM sessions").fetchone()[0],sessions.digest(token))
        with patch.dict(os.environ,{"ADMIN_PASSWORD":"different-password"}):
            self.assertFalse(sessions.valid(token))
        sessions.revoke(token)
        self.assertFalse(sessions.valid(token))
    def test_notification_dedup_and_filter(self):
        from . import activity
        for _ in range(2):activity.emit("tw:123","twitch","follow","Example","New follower")
        self.assertEqual(len(activity.events()),1)
        self.assertEqual(activity.chat_entries()[0]["activity"],"New follower")
        activity.put("settings",{"enabled":[]})
        self.assertEqual(activity.chat_entries(),[])
    def test_youtube_paid_message_once(self):
        from .livechat import Chat
        from datetime import datetime,timezone
        chat=Chat()
        item={"id":"paid-id","snippet":{"type":"superChatEvent","publishedAt":datetime.now(timezone.utc).isoformat(),"displayMessage":"Excellent","superChatDetails":{"amountDisplayString":"£10.00"}},"authorDetails":{"displayName":"Example"}}
        from . import youtube,twitch
        chat.apply([item,item],account_id="A")
        with patch.object(youtube,"load",return_value={"channel":{"id":"A","title":"Tactical"}}),patch.object(twitch,"load",return_value={}),patch.object(m,"managed_destinations",None):
            rows=[x for x in chat.read()["messages"] if x["id"]=="paid-id"]
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]["activity"],"Super Chat")
        self.assertIn("£10.00",rows[0]["text"])
        self.assertIn("Excellent",rows[0]["text"])
    def test_twitch_event_and_gift_dedup(self):
        from . import twitch,activity
        from datetime import datetime,timezone
        packet={"metadata":{"message_id":"unique","message_timestamp":datetime.now(timezone.utc).isoformat()},"payload":{"subscription":{"type":"channel.follow"},"event":{"user_name":"Example"}}}
        twitch.ingest(packet);twitch.ingest(packet)
        self.assertEqual(len(activity.events()),1)
        twitch.ingest_alert(packet,"channel.subscribe",{"is_gift":True})
        self.assertEqual(len(activity.events()),1)
    def test_subscriber_baseline(self):
        from . import subscribers,activity
        from datetime import datetime,timezone
        def item(i):return {"id":i,"snippet":{"publishedAt":datetime.now(timezone.utc).isoformat()},"subscriberSnippet":{"title":i}}
        with patch.object(subscribers.youtube,"load",return_value={"channel":{"id":"test"}}),patch.object(subscribers,"api",side_effect=[{"items":[item("old")]},{"items":[item("new"),item("old")]},{"items":[item("new"),item("old")]}]):
            subscribers.poll();self.assertEqual(activity.events(),[])
            subscribers.poll();subscribers.poll()
        self.assertEqual(len(activity.events()),1)
        self.assertEqual(activity.events()[0]["name"],"new")
    def test_background_collection(self):
        from .livechat import Chat
        chat=Chat();chat.last_view=-100
        self.assertFalse(chat.interested())
        chat.collect_live=lambda:True
        self.assertTrue(chat.interested())

class AccountTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from . import accounts,youtube,twitch,connections
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root=Path(self.tmp.name)
        for p in (patch.object(accounts,"FILE",root/"accounts.enc"),patch.object(connections,"ROOT",root),patch.object(youtube,"TOKEN",root/"youtube.enc"),patch.object(twitch,"TOKEN",root/"twitch.enc"),patch.object(m,"managed_destinations",None),patch.object(m,"managed_event",None),patch.object(m,"managed_extra",[]),patch.object(m,"managed_phase","idle"),patch.object(m,"managed_error",None),patch.object(m,"managed_details",None),patch.object(m,"managed_lock",asyncio.Lock()),patch.object(m,"supervisor",m.Supervisor()),patch.object(m,"read_source",return_value={"ready":False})):
            p.start();self.addCleanup(p.stop)
    async def test_switch_keeps_keys_separate(self):
        from . import accounts,youtube,connections
        a={"channel":{"id":"A","title":"Tactical"},"access_token":"secret-a"}
        b={"channel":{"id":"B","title":"Farm"},"access_token":"secret-b"}
        youtube.save(a)
        connections.save({"youtube":{"key":"key-a","url":connections.URLS["youtube"],"bitrate":6000,"auto":False}})
        accounts.install("youtube",b)
        self.assertEqual(youtube.load()["channel"]["id"],"B")
        self.assertEqual(connections.get("youtube")["key"],"")
        await m.update_connection("youtube",m.Connection(account_id="B",key="key-b",url=connections.URLS["youtube"]))
        accounts.install("youtube",accounts.get("youtube","A")["token"])
        self.assertEqual(connections.get("youtube")["key"],"key-a")
        self.assertEqual(accounts.get("youtube","B")["connection"]["key"],"key-b")
        self.assertNotIn(b"secret-a",accounts.FILE.read_bytes())
        self.assertNotIn("token",accounts.listing("youtube","A")[0])
    async def test_twitch_separate_keys(self):
        from . import accounts,twitch,connections
        a={"user_id":"123","login":"tactical","access_token":"a"}
        b={"user_id":"456","login":"farm","access_token":"b"}
        twitch.save(a)
        connections.save({"twitch":{"key":"twitch-a","url":connections.URLS["twitch"],"bitrate":6000,"auto":False}})
        accounts.install("twitch",b)
        self.assertEqual(connections.get("twitch")["key"],"")
        await m.update_connection("twitch",m.Connection(account_id="456",key="twitch-b",url=connections.URLS["twitch"]))
        accounts.install("twitch",accounts.get("twitch","123")["token"])
        self.assertEqual(connections.get("twitch")["key"],"twitch-a")
        self.assertEqual(accounts.get("twitch","456")["connection"]["key"],"twitch-b")
    async def test_stale_key_edit_rejected(self):
        from . import youtube,connections
        youtube.save({"channel":{"id":"B","title":"Farm"}})
        with self.assertRaises(HTTPException) as e:
            await m.update_connection("youtube",m.Connection(account_id="A",key="wrong",url=connections.URLS["youtube"]))
        self.assertEqual(e.exception.status_code,409)
        self.assertEqual(connections.get("youtube")["key"],"")
    async def test_account_mutations_require_idle(self):
        from . import accounts
        with patch.object(m,"managed_destinations",["youtube"]):
            with self.assertRaises(HTTPException):accounts.ensure_idle()
        with patch.object(m,"read_source",return_value={"ready":True}):
            with self.assertRaises(HTTPException):accounts.ensure_idle()
        with patch.object(m,"read_source",return_value=None):
            with self.assertRaises(HTTPException):accounts.ensure_idle()
        accounts.ensure_idle()

class ProfileAccountTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp=AccountTests.asyncSetUp
    async def test_profile_switches_both_accounts(self):
        from . import accounts,youtube,twitch,profiles,connections
        youtube.save({"channel":{"id":"A","title":"Tactical"}})
        twitch.save({"user_id":"1","login":"tactical"})
        accounts.remember("youtube",{"channel":{"id":"B","title":"Farmer"}})
        accounts.remember("twitch",{"user_id":"2","login":"farmer"},{"key":"farm-key","url":connections.URLS["twitch"],"bitrate":6000,"auto":False})
        p=profiles.Profile(name="Farmer Marine",destinations=["youtube","twitch"],youtube_channel_id="B",twitch_account_id="2",accent="green")
        result=profiles.apply_profile(p)
        self.assertEqual(result["youtube"]["id"],"B")
        self.assertEqual(result["twitch"]["id"],"2")
        self.assertEqual(youtube.load()["channel"]["id"],"B")
        self.assertEqual(twitch.load()["user_id"],"2")
        self.assertEqual(connections.get("twitch")["key"],"farm-key")
        self.assertIsNone(m.managed_destinations)
        self.assertFalse(m.supervisor.tasks)
    async def test_missing_account_does_not_switch_first_platform(self):
        from . import accounts,youtube,twitch,profiles
        youtube.save({"channel":{"id":"A","title":"Tactical"}})
        twitch.save({"user_id":"1","login":"tactical"})
        accounts.remember("youtube",{"channel":{"id":"B","title":"Farmer"}})
        p=profiles.Profile(name="Missing Twitch",destinations=["youtube","twitch"],youtube_channel_id="B",twitch_account_id="missing")
        with self.assertRaises(HTTPException):profiles.apply_profile(p)
        self.assertEqual(youtube.load()["channel"]["id"],"A")
        self.assertEqual(twitch.load()["user_id"],"1")
    async def test_legacy_profile_requires_explicit_binding(self):
        from . import profiles
        p=profiles.Profile(name="Legacy",destinations=["twitch"])
        with self.assertRaises(HTTPException) as e:profiles.apply_profile(p)
        self.assertEqual(e.exception.status_code,409)
    async def test_profile_cannot_switch_armed_session(self):
        from . import profiles
        p=profiles.Profile(name="Blocked",destinations=["youtube"],youtube_channel_id="A")
        with patch.object(m,"managed_destinations",["youtube"]):
            with self.assertRaises(HTTPException):profiles.apply_profile(p)

class ChannelChatTests(unittest.TestCase):
    def setUp(self):
        from . import activity
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        p=patch.object(activity,"DB",Path(self.tmp.name)/"activity.sqlite")
        p.start();self.addCleanup(p.stop)
    def test_notifications_are_account_scoped(self):
        from . import activity
        activity.emit("a","youtube","super_chat","Tactical fan",account_id="A")
        activity.emit("b","youtube","super_chat","Farmer fan",account_id="B")
        activity.emit("legacy","youtube","super_chat","Unknown")
        self.assertEqual([x["author"] for x in activity.chat_entries({"youtube":"B"})],["Farmer fan"])
        self.assertEqual(len(activity.events()),3)
    def test_chat_and_stats_follow_account(self):
        from . import youtube,twitch,activity
        from .livechat import Chat
        from .viewer_stats import viewer_stats
        chat=Chat()
        chat.messages={"old":{"id":"old","platform":"YouTube","account_id":"A","author":"Old","time":""},"new":{"id":"new","platform":"YouTube","account_id":"B","author":"New","time":""}}
        activity.emit("old-event","youtube","member","Old fan",account_id="A")
        activity.emit("new-event","youtube","member","New fan",account_id="B")
        with patch.object(youtube,"load",return_value={"channel":{"id":"B","title":"Farmer Marine"}}),patch.object(twitch,"load",return_value={"user_id":"2","login":"farmer"}),patch.object(twitch,"snapshot",return_value=("Connected",[{"id":"tw","platform":"Twitch","account_id":"2","author":"Twitch fan","time":""}])),patch.object(m,"managed_destinations",["youtube"]),patch.object(viewer_stats,"snapshot",return_value={"youtube":{"account_id":"A","viewers":20},"twitch":{"account_id":"2","viewers":8}}):
            data=chat.read()
        self.assertEqual({x["author"] for x in data["messages"]},{"New","New fan"})
        self.assertEqual(data["accounts"]["youtube"]["name"],"Farmer Marine")
        self.assertIsNone(data["audience"]["youtube"]["viewers"])
        self.assertIsNone(data["audience"]["twitch"]["viewers"])
    def test_stale_reply_rejected_without_platform_write(self):
        from . import platform_actions,youtube
        with patch.object(youtube,"load",return_value={"channel":{"id":"B"}}),patch.object(platform_actions,"last_sent",-100),patch.object(m,"managed_destinations",["youtube"]),patch.object(platform_actions,"api") as api:
            result=platform_actions.send(platform_actions.ChatMessage(destination="youtube",text="test",account_ids={"youtube":"A"}))
        self.assertFalse(result["youtube"]["sent"])
        api.assert_not_called()
    def test_unselected_reply_rejected(self):
        from . import platform_actions
        with patch.object(platform_actions,"last_sent",-100),patch.object(m,"managed_destinations",["youtube"]),patch.object(platform_actions,"tw_request") as req:
            result=platform_actions.send(platform_actions.ChatMessage(destination="twitch",text="test",account_ids={"twitch":"2"}))
        self.assertFalse(result["twitch"]["sent"])
        req.assert_not_called()
    def test_twitch_old_broadcaster_packet_ignored(self):
        from . import twitch,activity
        from datetime import datetime,timezone
        packet={"metadata":{"message_id":"old-packet","message_timestamp":datetime.now(timezone.utc).isoformat()},"payload":{"subscription":{"type":"channel.follow"},"event":{"broadcaster_user_id":"1","user_name":"Old fan"}}}
        with patch.object(twitch,"load",return_value={"user_id":"2"}):twitch.ingest(packet)
        self.assertEqual(activity.events(),[])

class MultiOutputTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp=AccountTests.asyncSetUp
    async def test_secondary_token_context_isolated(self):
        from . import accounts,youtube,multi_outputs
        youtube.save({"channel":{"id":"A"},"access_token":"primary"})
        accounts.remember("youtube",{"channel":{"id":"B"},"access_token":"secondary"})
        self.assertEqual(multi_outputs.scoped("B",youtube.load)["access_token"],"secondary")
        self.assertEqual(youtube.load()["access_token"],"primary")
        with accounts.youtube_context("B"):
            youtube.save({"channel":{"id":"B"},"access_token":"refreshed"})
        self.assertEqual(accounts.get("youtube","B")["token"]["access_token"],"refreshed")
        self.assertEqual(youtube.load()["access_token"],"primary")
    async def test_duplicate_channel_rejected(self):
        from . import multi_outputs
        with self.assertRaises(HTTPException):multi_outputs.prepare(multi_outputs.Target(account_id="A",video_id="abcdefghijk"),"A")
    async def test_secondary_reply_exact_event(self):
        from . import platform_actions,broadcasts,accounts
        row={"account_id":"B","video_id":"abcdefghijk","channel_name":"Farm"}
        seen=[]
        def fake_api(*args,**kw):
            seen.append(accounts.yt_context.get())
            self.assertEqual(args[3]["snippet"]["liveChatId"],"chat-b")
        with patch.object(m,"managed_extra",[row]),patch.object(m,"managed_phase","live"),patch.object(platform_actions,"last_sent",-100),patch.object(broadcasts,"owned",return_value={"snippet":{"liveChatId":"chat-b"},"status":{"lifeCycleStatus":"live"}}),patch.object(platform_actions,"api",side_effect=fake_api):
            result=platform_actions.send(platform_actions.ChatMessage(destination="youtube:B",text="test",account_ids={"youtube:B":"B"}))
        self.assertTrue(result["youtube:B"]["sent"])
        self.assertEqual(seen,["B"])
    async def test_unselected_secondary_reply_rejected(self):
        from . import platform_actions
        with patch.object(m,"managed_extra",[]),patch.object(platform_actions,"last_sent",-100),patch.object(platform_actions,"api") as api:
            result=platform_actions.send(platform_actions.ChatMessage(destination="youtube:B",text="test",account_ids={"youtube:B":"B"}))
        self.assertFalse(result["youtube:B"]["sent"])
        api.assert_not_called()
    async def test_end_attempts_secondary_after_primary_error(self):
        from . import multi_outputs
        row={"account_id":"B","video_id":"abcdefghijk","channel_name":"Farm"}
        with patch.object(m,"managed_destinations",["youtube"]),patch.object(m,"managed_event","abcdefghijk"),patch.object(m,"managed_phase","live"),patch.object(m,"managed_extra",[row]),patch.object(m,"owned",side_effect=HTTPException(502,"Unavailable")),patch.object(m,"persist_managed"),patch.object(multi_outputs,"finish",return_value={"state":"complete"}) as finish:
            await m.automatic_end()
            finish.assert_called_once_with(row)
            self.assertEqual(m.managed_phase,"blocked")
    async def test_second_channel_verified_before_worker_start(self):
        from . import multi_outputs
        row={"account_id":"B","video_id":"abcdefghijk","stream_id":"b","channel_name":"Farm"}
        with patch.object(m,"managed_destinations",["youtube"]),patch.object(m,"managed_event","abcdefghijk"),patch.object(m,"managed_phase","armed"),patch.object(m,"managed_error",None),patch.object(m,"managed_extra",[row]),patch.object(m,"route_credentials",return_value={"event":{},"key":"a","url":"rtmps://example.invalid/live2"}),patch.object(m,"read_source",return_value={"ready":True}),patch.object(multi_outputs,"credentials",side_effect=HTTPException(409,"Wrong binding")),patch.object(m.supervisor,"start",new_callable=AsyncMock) as start,patch.object(m,"persist_managed"):
            await m.automatic_begin()
            start.assert_not_awaited()
            self.assertEqual(m.managed_phase,"blocked")

class ObsCredentialsTests(unittest.IsolatedAsyncioTestCase):
    async def test_obs_recovery_access(self):
        from . import sessions
        import json
        from urllib.parse import parse_qs, urlsplit
        async def call(method, headers):
            messages=[]
            async def send(message): messages.append(message)
            async def receive(): return {"type":"http.request","body":b"","more_body":False}
            await m.app({"type":"http","asgi":{"version":"3.0"},"http_version":"1.1","method":method,"scheme":"https","path":"/api/obs/credentials","raw_path":b"/api/obs/credentials","query_string":b"","headers":headers,"client":("127.0.0.1",1234),"server":("test",443),"root_path":""},receive,send)
            return messages[0]["status"],dict(messages[0]["headers"]),b"".join(x.get("body",b"") for x in messages[1:])
        with tempfile.TemporaryDirectory() as tmp, patch.object(sessions,"DB",Path(tmp)/"sessions.sqlite"), patch.dict(os.environ,{"ADMIN_USER":"test","ADMIN_PASSWORD":"disposable-test-password","INGEST_USER":"fake obs","INGEST_PASSWORD":"fake&secret+? /"}):
            cookie=(b"cookie",(sessions.COOKIE+"="+sessions.issue()).encode())
            action=(b"x-bootneck-action",b"1")
            for headers,expected in [([action],401),([cookie],403),([action,(b"cookie",b"bootneck_session=fake-dock-token")],401)]:
                status,_,body=await call("POST",headers)
                self.assertEqual(status,expected);self.assertNotIn(b"fake",body)
            status,_,_=await call("GET",[cookie,action])
            self.assertEqual(status,405)
            status,headers,body=await call("POST",[cookie,action])
            self.assertEqual(status,200);self.assertIn(b"no-store",headers[b"cache-control"])
            data=json.loads(body)
            self.assertEqual(data["server"],"rtmps://stream.bootneckhosting.com:1936")
            self.assertEqual(urlsplit(data["key"]).path,"live")
            self.assertEqual(parse_qs(urlsplit(data["key"]).query),{"user":["fake obs"],"pass":["fake&secret+? /"]})
            with patch.dict(os.environ,{"INGEST_PASSWORD":""}):
                status,headers,body=await call("POST",[cookie,action])
                self.assertEqual(status,503);self.assertIn(b"no-store",headers[b"cache-control"]);self.assertNotIn(b"fake",body)

if __name__=="__main__":unittest.main(verbosity=2)
