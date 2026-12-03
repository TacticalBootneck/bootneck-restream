import unittest
from app.streaming import command
class CommandTests(unittest.TestCase):
    def test_default(self):
        args=command("twitch","1080p","rtmp://live.twitch.tv/app","test_key")
        self.assertIn("rtsp://media:8554/live",args)
        self.assertIn("libx264",args)
        self.assertIn("6000k",args)
    def test_youtube_qhd(self):
        self.assertIn("rtsp://media:8554/live",command("youtube","1440p","rtmps://example.com/live","test"))
    def test_twitch_qhd_rejected(self):
        with self.assertRaises(ValueError):
            command("twitch","1440p","rtmp://example.com/live","test")
    def test_youtube_copy(self):
        self.assertIn("copy",command("youtube","1440p","rtmps://example.com/live","test"))
    def test_kick_bitrate(self):
        self.assertIn("8000k",command("kick","1080p","rtmps://example.com/live","test",8000))
    def test_bad_url(self):
        with self.assertRaises(ValueError):
            command("youtube","1080p","file:///etc/passwd","test")
    def test_missing_key(self):
        with self.assertRaises(ValueError):
            command("kick","1080p","rtmps://example.com/live","")
