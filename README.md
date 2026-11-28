# Stremio Download Queue (Podman)

A reverse-proxy and download manager for a Stremio Streaming Server. The gateway forwards normal Stremio API and playback traffic to the official server. When a GET response has a Content-Disposition: attachment header, the gateway queues that request instead of sending the file to the browser. The manager downloads it in the background and exposes a WebUI.

## Containers

- stremio: upstream stremio/server:latest.
- gateway: listens on host port 11470, forwards normal requests, and intercepts attachment downloads.
- manager: download worker, SQLite queue, and WebUI on host port 8088.

## Start

Requires Podman and a Podman Compose provider.

~~~sh
git clone https://github.com/lydiaperspective/lyd-stremio-down-container.git
cd lyd-stremio-down-container
export INTERNAL_TOKEN="$(openssl rand -hex 32)"
podman compose -f podman-compose.yml up -d --build
~~~

Open the manager at http://HOST-IP:8088. Configure Stremio to use http://HOST-IP:11470 as its Streaming Server URL. Do not point Stremio directly at the upstream container; it is intentionally only reachable on the internal Podman network.

## Download behaviour

The gateway detects attachment responses by their HTTP Content-Disposition header. Normal Stremio API calls and playback responses are proxied unchanged. A captured request is stored as a relative path and query against the configured upstream Stremio server, then fetched by the manager. Queue state and downloads persist in Podman volumes.

The first version deliberately supports the HTTP streaming-server endpoint on port 11470. Port 12470 is Stremio's HTTPS endpoint; it is not published by this compose file, because intercepting HTTPS requires a TLS-terminating gateway and certificate configuration.

## Storage and configuration

- downloads volume: completed files.
- manager-data volume: SQLite queue database.
- stremio-data volume: official Stremio server state.
- INTERNAL_TOKEN: shared secret for gateway-to-manager queue requests. Set a strong random value before deployment.

Inspect logs:

~~~sh
podman compose -f podman-compose.yml logs -f gateway manager stremio
~~~

Stop:

~~~sh
podman compose -f podman-compose.yml down
~~~

## Important notes

- The WebUI is intended for a trusted LAN. Put it behind an authenticated reverse proxy before exposing it outside your home network.
- The current WebUI does not implement user accounts or TLS.
- The interceptor depends on Stremio returning Content-Disposition: attachment for its download response. If a Stremio version or stream provider omits that header, that download passes through normally rather than being queued.
- Use downloads only for content you are authorized to save.
