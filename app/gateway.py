import os

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse

UPSTREAM = os.getenv("STREMIO_UPSTREAM", "http://stremio:11470").rstrip("/")
MANAGER = os.getenv("MANAGER_URL", "http://manager:8080").rstrip("/")
TOKEN = os.getenv("INTERNAL_TOKEN", "change-this-token")
app = FastAPI(title="Stremio Download Gateway")
client = httpx.AsyncClient(timeout=None, follow_redirects=True)


@app.on_event("shutdown")
async def shutdown():
    await client.aclose()


@app.api_route("/{path:path}", methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
async def proxy(path: str, request: Request):
    rel_path = "/" + path
    query = request.url.query
    url = UPSTREAM + rel_path + (("?" + query) if query else "")
    incoming = {k: v for k, v in request.headers.items()
                if k.lower() not in ("host", "connection", "content-length", "accept-encoding")}
    body = await request.body()
    upstream_req = client.build_request(request.method, url, headers=incoming, content=body)
    upstream = await client.send(upstream_req, stream=True)

    disposition = upstream.headers.get("content-disposition", "")
    if request.method == "GET" and "attachment" in disposition.lower():
        try:
            queued = await client.post(
                MANAGER + "/internal/enqueue",
                json={
                    "path": rel_path,
                    "query": query,
                    "headers": {k: v for k, v in incoming.items()
                                if k.lower() in ("accept", "user-agent", "referer")},
                    "filename": disposition
                },
                headers={"Authorization": "Bearer " + TOKEN},
                timeout=15
            )
            queued.raise_for_status()
        except Exception:
            await upstream.aclose()
            return HTMLResponse("Download manager is unavailable; no download was queued.", status_code=503)
        await upstream.aclose()
        return HTMLResponse(
            "<!doctype html><meta name='viewport' content='width=device-width'>"
            "<title>Download queued</title><h2>Download added to Stremio queue</h2>"
            "<p>The video will download in the background. You can close this tab.</p>"
            "<p><a href='http://" + (request.url.hostname or "localhost") +
            ":8088'>Open download manager</a></p>",
            status_code=202
        )

    excluded = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
                "te", "trailers", "transfer-encoding", "upgrade"}
    headers = {k: v for k, v in upstream.headers.items() if k.lower() not in excluded}

    async def stream_body():
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()

    return StreamingResponse(stream_body(), status_code=upstream.status_code, headers=headers)
