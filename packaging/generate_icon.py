"""Render original Workbench icon for native packaging. No runtime Pillow dependency."""
from __future__ import annotations
import base64
import io
from pathlib import Path
from PIL import Image, ImageDraw

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "build" / "branding"


def render() -> Image.Image:
    # Matches assets/workbench.svg. Three log lanes with a highlighted event.
    img = Image.new("RGBA", (1024, 1024), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    draw.rounded_rectangle((64,64,960,960),208,fill="#163E34")
    draw.rounded_rectangle((91,91,933,933),181,outline="#396355",width=8)
    for y in (239,441,643):
        draw.rounded_rectangle((190,y,834,y+142),66,fill="#29594C")
        for pos,x in enumerate((246,372,498)):
            color="#F4BE65" if y==441 and pos==2 else "#E5F5EA"
            draw.rounded_rectangle((x,y+33,x+104,y+109),24,fill=color)
        center=y+71
        for line in (((651,center),(757,center)),((713,center-44),(757,center)),((757,center),(713,center+44))):
            draw.line(line, fill="#99E2BA", width=28)
            for x,yy in line:
                draw.ellipse((x-14,yy-14,x+14,yy+14),fill="#99E2BA")
    return img


def main():
    OUT.mkdir(parents=True,exist_ok=True)
    master=render()
    master.save(OUT/"kafka-workbench.ico",sizes=[(16,16),(24,24),(32,32),(48,48),(64,64),(128,128),(256,256)])
    master.save(OUT/"kafka-workbench.icns")
    master.resize((256,256),Image.Resampling.LANCZOS).save(OUT/"kafka-workbench.png")
    # Tk window icons work in source and packaged mode; include only a small PNG.
    buffer=io.BytesIO()
    master.resize((64,64),Image.Resampling.LANCZOS).save(buffer,format="PNG")
    encoded=base64.b64encode(buffer.getvalue()).decode("ascii")
    # Only update the tracked generated module when explicitly developing the icon.
    if "--update-source" in __import__("sys").argv:
        (ROOT/"branding.py").write_text('"""Generated small window icon from packaging/generate_icon.py."""\nICON_PNG_BASE64 = '+repr(encoded)+'\n',encoding="utf-8")
    print("Native icon assets generated")


if __name__=="__main__":
    main()
