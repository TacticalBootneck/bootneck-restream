# Bootneck Restream

Personal self-hosted OBS multistreaming and private unified chat service.

## V1 scope
- YouTube, Twitch and Kick destinations; custom RTMP/RTMPS for future Facebook support.
- 1080p and 1440p ingest; independent destination settings, passthrough preferred.
- YouTube OAuth, scheduled broadcast selection, creation, metadata, tags, hashtags in description, thumbnail upload and explicit broadcast lifecycle controls.
- Private read-only combined chat at `/chat`, suitable for an OBS browser dock; no merged chat on Twitch broadcast.
- Tactical Bootneck and Farmer Marine profiles.
- Docker Compose deployment on existing OVH Ubuntu server, after hardware and resource assessment.

## Architecture
Provisional MediaMTX ingest, FFmpeg independent supervised output workers, FastAPI, lightweight browser UI and SQLite. Start with passthrough. Mixed resolution transcoding requires measured capacity; never silently fall back to CPU encoding. Keep credentials encrypted or outside Git; authenticate dashboard and ingest; isolate internal services. No production deployment or DNS changes without approval.

## Status
Initial scope only; streaming engine, dashboard, chat adapters, OAuth and tests not yet implemented. Server hardware and provider credentials pending. Do not deploy yet.
