import numpy as np

from roc.webrtc import BLOCK, decode_stamp, encode_stamp, make_frame


def test_stamp_roundtrip():
    ms = 1_765_700_000_123
    strip = np.zeros((2 * BLOCK, 640), dtype=np.uint8)
    encode_stamp(strip, ms)
    assert decode_stamp(strip) == ms % (1 << 40)


def test_stamp_survives_mild_noise():
    ms = 987_654_321_000
    f = make_frame(5, ms)[:, :, 0].astype(int)
    rng = np.random.default_rng(0)
    noisy = np.clip(f + rng.integers(-40, 40, f.shape), 0, 255).astype(np.uint8)
    assert decode_stamp(noisy) == ms % (1 << 40)


def test_corrupt_strip_detected():
    strip = np.zeros((2 * BLOCK, 640), dtype=np.uint8)
    assert decode_stamp(strip) is None
