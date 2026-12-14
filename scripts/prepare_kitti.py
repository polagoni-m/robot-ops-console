#!/usr/bin/env python3
"""Copy a few KITTI raw velodyne frames + tracklet boxes into data/kitti/ for the viewers.

Boxes are the KITTI raw *tracklet annotations* (ground-truth labels, velodyne frame),
not detector outputs. Without a local KITTI raw copy, the committed single-frame sample
in data/kitti/sample/ is used.

  python scripts/prepare_kitti.py --raw ~/data/av/kitti_raw/2011_09_26 \
      --drive 2011_09_26_drive_0009_sync --frames 0 20 40 60 80
"""

from __future__ import annotations

import argparse
import json
import shutil
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "kitti"


def read_tracklets(xml_path: Path) -> dict[int, list[dict]]:
    """Return {frame_index: [box, ...]} with boxes as centre/size/yaw in the velodyne frame."""
    per_frame: dict[int, list[dict]] = {}
    root = ET.parse(xml_path).getroot()
    for item in root.find("tracklets").findall("item"):
        label = item.findtext("objectType")
        h, w, l_ = (float(item.findtext(k)) for k in ("h", "w", "l"))
        first = int(item.findtext("first_frame"))
        for k, pose in enumerate(item.find("poses").findall("item")):
            tx, ty, tz, rz = (float(pose.findtext(n)) for n in ("tx", "ty", "tz", "rz"))
            # tracklet translation is the bottom-centre of the box
            per_frame.setdefault(first + k, []).append(
                {"label": label, "center": [tx, ty, tz + h / 2], "size": [l_, w, h], "yaw": rz}
            )
    return per_frame


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", type=Path, help="KITTI raw date dir, e.g. ~/data/av/kitti_raw/2011_09_26")
    ap.add_argument("--drive", default="2011_09_26_drive_0009_sync")
    ap.add_argument("--frames", type=int, nargs="+", default=[0, 20, 40, 60, 80])
    a = ap.parse_args()
    (OUT / "frames").mkdir(parents=True, exist_ok=True)
    (OUT / "boxes").mkdir(parents=True, exist_ok=True)
    index = []
    if a.raw and (a.raw / a.drive).exists():
        drive_dir = a.raw / a.drive
        boxes = read_tracklets(drive_dir / "tracklet_labels.xml")
        short = a.drive.replace("_sync", "").split("_drive_")[-1]
        for f in a.frames:
            src = drive_dir / "velodyne_points" / "data" / f"{f:010d}.bin"
            name = f"drive{short}_{f:04d}"
            shutil.copyfile(src, OUT / "frames" / f"{name}.bin")
            (OUT / "boxes" / f"{name}.json").write_text(json.dumps(boxes.get(f, []), indent=1))
            index.append(
                {
                    "name": name,
                    "points": src.stat().st_size // 16,
                    "boxes": len(boxes.get(f, [])),
                    "source": "KITTI raw tracklet labels (ground truth)",
                }
            )
    else:
        sample = OUT / "sample"
        for binf in sorted(sample.glob("*.bin")):
            name = binf.stem
            shutil.copyfile(binf, OUT / "frames" / binf.name)
            shutil.copyfile(sample / f"{name}.json", OUT / "boxes" / f"{name}.json")
            nb = len(json.loads((sample / f"{name}.json").read_text()))
            index.append(
                {
                    "name": name,
                    "points": binf.stat().st_size // 16,
                    "boxes": nb,
                    "source": "KITTI raw tracklet labels (ground truth)",
                }
            )
    (OUT / "index.json").write_text(json.dumps(index, indent=1))
    for e in index:
        print(f"{e['name']}: {e['points']} points, {e['boxes']} boxes")


if __name__ == "__main__":
    main()
