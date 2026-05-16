import asyncio
import json
import secrets
import string
import struct
import time
from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse, Response
import uvicorn

from rtmp import RTMPServer


CONFIG_PATH = Path(__file__).parent / "config.json"

def load_config():
    defaults = {
        "rtmp_host": "0.0.0.0",
        "rtmp_port": 1935,
        "stream_key": "live",
        "http_host": "0.0.0.0",
        "http_port": 8080,
        "public_url": "",
        "token": "random",
        "ffmpeg_path": "ffmpeg",
    }
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            user_cfg = json.load(f)
        defaults.update(user_cfg)
    return defaults

CONFIG = load_config()

RTMP_HOST = CONFIG["rtmp_host"]
RTMP_PORT = CONFIG["rtmp_port"]
STREAM_KEY = CONFIG["stream_key"]
HTTP_HOST = CONFIG["http_host"]
HTTP_PORT = CONFIG["http_port"]
PUBLIC_URL = CONFIG["public_url"].rstrip("/")
TOKEN_MODE = CONFIG["token"]


def generate_token():
    alphabet = string.ascii_letters + string.digits
    return ''.join(secrets.choice(alphabet) for _ in range(32))


if TOKEN_MODE == "random":
    ACCESS_TOKEN = generate_token()
else:
    ACCESS_TOKEN = TOKEN_MODE


# FLV流分发
class FLVBroadcaster:
    def __init__(self):
        self.subscribers = set()
        self.flv_header = b'FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00'
        self.meta_tag = None
        self.aac_header_tag = None
        self.avc_header_tag = None
        self.active = False

    def build_tag(self, tag_type, timestamp, data):
        size = len(data)
        ts_low = timestamp & 0xFFFFFF
        ts_ext = (timestamp >> 24) & 0xFF
        tag = struct.pack('>B', tag_type)
        tag += struct.pack('>I', size)[1:]
        tag += struct.pack('>I', ts_low)[1:]
        tag += struct.pack('>B', ts_ext)
        tag += b'\x00\x00\x00'
        tag += data
        tag += struct.pack('>I', 11 + size)
        return tag

    async def on_connect(self):
        self.active = True
        self.meta_tag = None
        self.aac_header_tag = None
        self.avc_header_tag = None
        print("[FLV] 推流开始, 等待观众连接")

    async def on_disconnect(self):
        self.active = False
        for q in list(self.subscribers):
            await q.put(None)
        self.subscribers.clear()
        print("[FLV] 推流结束")

    async def on_flv_tag(self, msg_type, timestamp, data):
        # 处理metadata
        if msg_type == 18:
            if data[:2] == b'\x02\x00':
                slen = struct.unpack('>H', data[1:3])[0]
                prefix = data[3:3+slen]
                if prefix == b'@setDataFrame':
                    data = data[3+slen:]
            self.meta_tag = self.build_tag(18, 0, data)
            return

        # 缓存序列头(AVC/AAC decoder config)
        if msg_type == 9 and len(data) >= 2:
            if (data[0] & 0x0F) == 7 and data[1] == 0:
                self.avc_header_tag = self.build_tag(9, 0, data)
        if msg_type == 8 and len(data) >= 2:
            if (data[0] >> 4) == 10 and data[1] == 0:
                self.aac_header_tag = self.build_tag(8, 0, data)

        tag = self.build_tag(msg_type, timestamp, data)
        dead = []
        for q in self.subscribers:
            try:
                q.put_nowait(tag)
            except asyncio.QueueFull:
                dead.append(q)
        for q in dead:
            self.subscribers.discard(q)
            await q.put(None)

    async def subscribe(self):
        q = asyncio.Queue(maxsize=300)
        self.subscribers.add(q)
        try:
            yield self.flv_header
            if self.meta_tag:
                yield self.meta_tag
            if self.avc_header_tag:
                yield self.avc_header_tag
            if self.aac_header_tag:
                yield self.aac_header_tag
            while True:
                tag = await q.get()
                if tag is None:
                    break
                yield tag
        finally:
            self.subscribers.discard(q)


broadcaster = FLVBroadcaster()
rtmp_server = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global rtmp_server

    rtmp_server = RTMPServer(host=RTMP_HOST, port=RTMP_PORT)
    rtmp_server.on_connect = broadcaster.on_connect
    rtmp_server.on_disconnect = broadcaster.on_disconnect
    rtmp_server.on_flv_tag = broadcaster.on_flv_tag

    await rtmp_server.start()

    def watch_url():
        if PUBLIC_URL:
            base = PUBLIC_URL if "://" in PUBLIC_URL else f"http://{PUBLIC_URL}"
            return f"{base}/watch?token={ACCESS_TOKEN}"
        return f"http://{HTTP_HOST}:{HTTP_PORT}/watch?token={ACCESS_TOKEN}"

    print(f"\n{'='*50}")
    print(f"  FakeLive 屏幕共享服务已启动")
    print(f"{'='*50}")
    print(f"  OBS服务器:   rtmp://{RTMP_HOST}:{RTMP_PORT}")
    print(f"  OBS串流码:   {STREAM_KEY}")
    print(f"  观看地址:    {watch_url()}")
    print(f"  Token:       {ACCESS_TOKEN}")
    print(f"{'='*50}\n")

    yield

    await rtmp_server.stop()


app = FastAPI(lifespan=lifespan)


def verify_token(token: str):
    if not token or token != ACCESS_TOKEN:
        raise HTTPException(status_code=403, detail="无效的访问令牌")


@app.get("/", response_class=HTMLResponse)
async def index():
    return """<!DOCTYPE html><html><body style="display:flex;align-items:center;justify-content:center;height:100vh;margin:0;background:#111;color:#eee;font-family:sans-serif"><h2>FakeLive - 请使用带token的链接访问</h2></body></html>"""


@app.get("/watch", response_class=HTMLResponse)
async def watch(token: str = Query(None)):
    verify_token(token)
    return get_player_html(token)


@app.get("/live/stream.flv")
async def stream_flv(token: str = Query(None)):
    verify_token(token)
    if not broadcaster.active:
        raise HTTPException(status_code=503, detail="当前没有推流")
    return StreamingResponse(
        broadcaster.subscribe(),
        media_type="video/x-flv",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive"},
    )


@app.get("/api/status")
async def status(token: str = Query(None)):
    verify_token(token)
    return {
        "stream_active": broadcaster.active,
        "viewers": len(broadcaster.subscribers),
    }


def get_player_html(token: str):
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>FakeLive</title>
<style>
* {{ margin:0; padding:0; box-sizing:border-box; }}
body {{ background:#0a0a0a; color:#e0e0e0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif; height:100vh; display:flex; flex-direction:column; }}
.header {{ padding:12px 20px; background:#141414; border-bottom:1px solid #222; display:flex; align-items:center; justify-content:space-between; }}
.header h1 {{ font-size:16px; font-weight:500; }}
.info {{ display:flex; align-items:center; gap:12px; }}
.status {{ font-size:12px; padding:4px 10px; border-radius:12px; background:#1a1a1a; }}
.status.live {{ background:#1a2e1a; color:#4caf50; }}
.status.offline {{ background:#2e1a1a; color:#f44336; }}
.viewers {{ font-size:12px; color:#888; }}
.player-wrap {{ flex:1; display:flex; align-items:center; justify-content:center; background:#000; position:relative; }}
video {{ max-width:100%; max-height:100%; width:100%; height:100%; object-fit:contain; }}
.overlay {{ position:absolute; inset:0; display:flex; align-items:center; justify-content:center; background:rgba(0,0,0,0.8); flex-direction:column; gap:12px; }}
.overlay p {{ font-size:14px; color:#888; }}
.spinner {{ width:32px; height:32px; border:3px solid #333; border-top-color:#666; border-radius:50%; animation:spin 1s linear infinite; }}
@keyframes spin {{ to {{ transform:rotate(360deg); }} }}
</style>
</head>
<body>
<div class="header">
  <h1>FakeLive</h1>
  <div class="info">
    <span class="viewers" id="viewers"></span>
    <span class="status offline" id="statusBadge">等待推流</span>
  </div>
</div>
<div class="player-wrap">
  <video id="video" autoplay playsinline></video>
  <div class="overlay" id="overlay">
    <div class="spinner"></div>
    <p>等待主播开始推流...</p>
  </div>
</div>
<script src="https://cdn.jsdelivr.net/npm/mpegts.js@1.7.3/dist/mpegts.min.js"></script>
<script>
const token = "{token}";
const video = document.getElementById("video");
const overlay = document.getElementById("overlay");
const badge = document.getElementById("statusBadge");
const viewersEl = document.getElementById("viewers");
const flvUrl = "/live/stream.flv?token=" + token;
const statusUrl = "/api/status?token=" + token;
let player = null;

function showLive() {{
  overlay.style.display = "none";
  badge.textContent = "LIVE";
  badge.className = "status live";
}}

function showOffline() {{
  overlay.style.display = "flex";
  badge.textContent = "等待推流";
  badge.className = "status offline";
  viewersEl.textContent = "";
}}

function startPlayer() {{
  if (player) destroyPlayer();
  if (!mpegts.isSupported()) return;
  player = mpegts.createPlayer({{
    type: "flv",
    url: flvUrl,
    isLive: true,
  }}, {{
    enableStashBuffer: false,
    stashInitialSize: 384,
    autoCleanupSourceBuffer: true,
    autoCleanupMaxBackwardDuration: 10,
    autoCleanupMinBackwardDuration: 5,
    liveBufferLatencyChasing: true,
    liveBufferLatencyMaxLatency: 2.0,
    liveBufferLatencyMinRemain: 0.5,
    fixAudioTimestampGap: false,
  }});
  player.attachMediaElement(video);
  player.load();
  player.play();
  player.on(mpegts.Events.ERROR, () => {{ destroyPlayer(); showOffline(); }});
  showLive();
}}

function destroyPlayer() {{
  if (!player) return;
  player.pause();
  player.unload();
  player.detachMediaElement();
  player.destroy();
  player = null;
}}

async function checkStatus() {{
  try {{
    const res = await fetch(statusUrl);
    const data = await res.json();
    if (data.stream_active && !player) startPlayer();
    else if (!data.stream_active && player) {{ destroyPlayer(); showOffline(); }}
    if (data.stream_active) viewersEl.textContent = data.viewers + " 观看";
  }} catch(e) {{}}
}}

setInterval(checkStatus, 3000);
checkStatus();
</script>
</body>
</html>"""


if __name__ == "__main__":
    uvicorn.run(app, host=HTTP_HOST, port=HTTP_PORT)
