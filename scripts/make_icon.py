"""Draws app/static/app.ico (the clapperboard from favicon.svg) for Windows shortcuts.
Needs Pillow only to (re)generate the icon:  pip install pillow && python scripts/make_icon.py
"""
import math
from pathlib import Path

from PIL import Image, ImageDraw

S = 16  # supersampling: draw on a 64*S canvas (same coordinates as favicon.svg), then downscale
DARK, LIGHT, GREY, LINE = (43, 47, 54, 255), (242, 243, 245, 255), (138, 143, 152, 255), (91, 97, 107, 255)


def p(x, y):
    return (x * S, y * S)


def rotate(pts, cx, cy, deg):
    a = math.radians(deg)
    out = []
    for x, y in pts:
        dx, dy = x - cx, y - cy
        out.append((cx + dx * math.cos(a) - dy * math.sin(a), cy + dx * math.sin(a) + dy * math.cos(a)))
    return out


def poly(d, pts, fill):
    d.polygon([p(x, y) for x, y in pts], fill=fill)


img = Image.new("RGBA", (64 * S, 64 * S), (0, 0, 0, 0))
d = ImageDraw.Draw(img)

# board
d.rounded_rectangle([p(6, 26), p(58, 58)], radius=4 * S, fill=DARK)
d.rectangle([p(6, 26), p(58, 35)], fill=LIGHT)
for x0 in (14, 30, 46):
    poly(d, [(x0, 26), (x0 + 6, 35), (x0 + 13, 35), (x0 + 7, 26)], DARK)

# clapper stick (rotated -16 degrees around 8,24)
stick = [(6, 14), (58, 14), (58, 23), (6, 23)]
poly(d, rotate(stick, 8, 24, -16), LIGHT)
for x0 in (10, 26, 42):
    poly(d, rotate([(x0, 14), (x0 + 6, 23), (x0 + 13, 23), (x0 + 7, 14)], 8, 24, -16), DARK)

d.ellipse([p(6, 22.5), p(12, 28.5)], fill=GREY)
d.rounded_rectangle([p(12, 41), p(52, 44)], radius=1.5 * S, fill=LINE)
d.rounded_rectangle([p(12, 48), p(38, 51)], radius=1.5 * S, fill=LINE)

out = Path(__file__).resolve().parent.parent / "app" / "static" / "app.ico"
big = img.resize((256, 256), Image.LANCZOS)
big.save(out, sizes=[(16, 16), (24, 24), (32, 32), (48, 48), (64, 64), (128, 128), (256, 256)])
print("wrote", out)

# stop variant: same board with a red "stop" badge in the corner
stop = big.copy()
sd = ImageDraw.Draw(stop)
sd.ellipse([140, 140, 252, 252], fill=(220, 38, 38, 255), outline=(255, 255, 255, 255), width=8)
sd.rounded_rectangle([174, 174, 218, 218], radius=5, fill=(255, 255, 255, 255))
stop_out = out.with_name("app-stop.ico")
stop.save(stop_out, sizes=[(16, 16), (24, 24), (32, 32), (48, 48), (64, 64), (128, 128), (256, 256)])
print("wrote", stop_out)
