"""
Records the README GIF: Grafana's *Pipeline health* dashboard while the Flink
TaskManager is killed and recovers.

    docker compose up -d --build            # let it run ~3 minutes first
    python scripts/demo/record_gif.py       # ~2 minutes; writes assets/demo-taskmanager-kill.gif

It screenshots the dashboard every FRAME_MS for RECORD_S seconds, SIGKILLs the
TaskManager KILL_AT_S seconds in, starts it again DOWN_S seconds later, and
writes a GIF that plays at SPEEDUP times real time, with a caption per frame
saying what is happening (wall-clock seconds since the kill). Needs Node with
Playwright and Pillow.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

from PIL import Image, ImageDraw, ImageFont

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
URL = ("http://localhost:3000/d/pipeline-health/pipeline-health?orgId=1&kiosk&refresh=5s&from=now-5m&to=now")
RECORD_S = int(os.environ.get("RECORD_S", "90"))
KILL_AT_S = int(os.environ.get("KILL_AT_S", "10"))
DOWN_S = int(os.environ.get("DOWN_S", "15"))
FRAME_MS = int(os.environ.get("FRAME_MS", "2000"))
SPEEDUP = float(os.environ.get("SPEEDUP", "3"))
OUT = os.path.join(ROOT, "assets", "demo-taskmanager-kill.gif")


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def chaos(events):
    time.sleep(KILL_AT_S)
    events["kill"] = time.time() * 1000
    compose("kill", "taskmanager")
    time.sleep(DOWN_S)
    events["start"] = time.time() * 1000
    compose("start", "taskmanager")


def caption(t_ms, events):
    if "kill" not in events or t_ms < events["kill"]:
        return "Steady state: 2 nurses replayed in real time"
    since = (t_ms - events["kill"]) / 1000
    if "start" not in events or t_ms < events["start"]:
        return f"TaskManager SIGKILLed: +{since:.0f} s (processing stopped)"
    down = (events["start"] - events["kill"]) / 1000
    return f"+{since:.0f} s since the kill; TaskManager started again at +{down:.0f} s, job restores from checkpoint"


def main():
    tmp = tempfile.mkdtemp(prefix="gif-")
    events: dict = {}
    t = threading.Thread(target=chaos, args=(events,))
    t.start()
    subprocess.run(["node", os.path.join(os.path.dirname(__file__), "screenshots.js"), URL, tmp,
                    str(RECORD_S), str(FRAME_MS)], check=True)
    t.join()
    times = dict(line.split() for line in open(os.path.join(tmp, "times.txt")))
    font = ImageFont.load_default(size=22)
    frames = []
    for i in sorted(times, key=int):
        img = Image.open(os.path.join(tmp, f"frame-{int(i):04d}.png")).convert("RGB")
        img = img.resize((960, int(img.height * 960 / img.width)), Image.LANCZOS)
        d = ImageDraw.Draw(img)
        d.rectangle([0, img.height - 40, img.width, img.height], fill=(20, 20, 20))
        d.text((12, img.height - 33), caption(float(times[i]), events), fill=(255, 255, 255), font=font)
        frames.append(img.quantize(colors=128, method=Image.Quantize.MEDIANCUT))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    frames[0].save(OUT, save_all=True, append_images=frames[1:], loop=0,
                   duration=int(FRAME_MS / SPEEDUP), optimize=True)
    shutil.rmtree(tmp)
    print(f"wrote {OUT}: {len(frames)} frames, {len(frames) * FRAME_MS / SPEEDUP / 1000:.0f} s playback, "
          f"{os.path.getsize(OUT) / 1e6:.1f} MB")


if __name__ == "__main__":
    sys.exit(main())
