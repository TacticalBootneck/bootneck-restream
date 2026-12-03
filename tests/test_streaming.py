import unittest
from app.streaming import command
class CommandTests(unittest.TestCase):
    def test_default(self):
        args=command("twitch","1080p","rtmp://live.twitch.tv/app","test_key")
        self.assertIn("rtsp://media:8554/hd",args)
        self.assertIn("copy",args)
    def test_youtube_qhd(self):
        self.assertIn("rtsp://media:8554/qhd",command("youtube","1440p","rtmps://example.com/live","test"))
    def test_twitch_qhd_rejected(self):
        with self.assertRaises(ValueError):
            command("twitch","1440p","rtmp://example.com/live","test")
    def test_bad_url(self):
        with self.assertRaises(ValueError):
            command("youtube","1080p","file:///etc/passwd","test")
    def test_missing_key(self):
        with self.assertRaises(ValueError):
            command("kick","1080p","rtmps://example.com/live","")
