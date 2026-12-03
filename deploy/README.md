# Deployment preparation

Create a DNS CNAME for stream.bootneckhosting.com pointing to the OVH server hostname. Confirm DNS resolution, existing Caddy configuration and firewall rules before applying the example site block. Do not overwrite the existing Caddyfile. Validate the merged configuration with caddy validate before reloading. Dashboard is loopback-only behind HTTPS; ingest is currently loopback-only and requires an SSH tunnel for development. Public ingest requires a separately reviewed authenticated encrypted transport. No production deployment yet.
