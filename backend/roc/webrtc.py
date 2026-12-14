"""WebRTC video via aiortc.

The source is a synthetic test pattern (no camera): each frame carries its capture
time (unix ms) encoded as 40 black/white 16x16 blocks in the top two block rows
(row 1 = bits, row 2 = inverted bits as a validity check). The browser decodes the
blocks from the rendered video and subtracts from its own clock (same host), giving
a capture-to-render latency for the pipeline encode -> RTP -> decode -> render.
"""

from __future__ import annotations

import asyncio
import fractions
import time

import numpy as np

BITS = 40
BLOCK = 16
W, H = 640, 360
FPS = 30


def encode_stamp(img: np.ndarray, ms: int) -> None:
    for i in range(BITS):
        bit = (ms >> (BITS - 1 - i)) & 1
        v = 255 if bit else 0
        img[0:BLOCK, i * BLOCK : (i + 1) * BLOCK] = v
        img[BLOCK : 2 * BLOCK, i * BLOCK : (i + 1) * BLOCK] = 255 - v


def decode_stamp(gray: np.ndarray) -> int | None:
    """Reference decoder (the browser implements the same logic in TypeScript)."""
    ms = 0
    for i in range(BITS):
        cx = i * BLOCK + BLOCK // 2
        a = gray[BLOCK // 2, cx] > 127
        b = gray[BLOCK + BLOCK // 2, cx] > 127
        if a == b:
            return None
        ms = (ms << 1) | int(a)
    return ms


def make_frame(n: int, ms: int) -> np.ndarray:
    img = np.zeros((H, W, 3), dtype=np.uint8)
    # moving colour bars so the encoder has real motion to code
    bars = np.array(
        [[192, 192, 192], [192, 192, 0], [0, 192, 192], [0, 192, 0], [192, 0, 192], [192, 0, 0], [0, 0, 192]],
        dtype=np.uint8,
    )
    xs = (np.arange(W) + n * 4) % W
    img[2 * BLOCK :, :] = bars[(xs * len(bars)) // W][None, :, :]
    # moving box
    bx = (n * 6) % (W - 60)
    img[200:260, bx : bx + 60] = 255
    gray_strip = np.zeros((2 * BLOCK, W), dtype=np.uint8)
    encode_stamp(gray_strip, ms)
    img[: 2 * BLOCK] = gray_strip[:, :, None]
    return img


try:
    from aiortc import RTCPeerConnection, RTCSessionDescription, VideoStreamTrack
    from av import VideoFrame

    class TimestampPatternTrack(VideoStreamTrack):
        kind = "video"

        def __init__(self) -> None:
            super().__init__()
            self.n = 0
            self.t0 = None

        async def recv(self) -> VideoFrame:
            if self.t0 is None:
                self.t0 = time.monotonic()
            target = self.t0 + self.n / FPS
            delay = target - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            ms = int(time.time() * 1000)
            frame = VideoFrame.from_ndarray(make_frame(self.n, ms), format="rgb24")
            frame.pts = self.n * (90000 // FPS)
            frame.time_base = fractions.Fraction(1, 90000)
            self.n += 1
            return frame

    AIORTC_AVAILABLE = True
except ImportError:  # pragma: no cover
    AIORTC_AVAILABLE = False


class WebRTCManager:
    def __init__(self) -> None:
        self.pcs: set = set()

    async def answer(self, sdp: str, typ: str) -> dict:
        if not AIORTC_AVAILABLE:
            raise RuntimeError("aiortc not installed")
        pc = RTCPeerConnection()
        self.pcs.add(pc)

        @pc.on("connectionstatechange")
        async def _state() -> None:
            if pc.connectionState in ("failed", "closed"):
                await pc.close()
                self.pcs.discard(pc)

        pc.addTrack(TimestampPatternTrack())
        await pc.setRemoteDescription(RTCSessionDescription(sdp=sdp, type=typ))
        answer = await pc.createAnswer()
        await pc.setLocalDescription(answer)
        return {"sdp": pc.localDescription.sdp, "type": pc.localDescription.type}

    async def close(self) -> None:
        await asyncio.gather(*(pc.close() for pc in self.pcs), return_exceptions=True)
        self.pcs.clear()
