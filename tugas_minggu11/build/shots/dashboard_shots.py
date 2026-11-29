"""Screenshots of the Streamlit dashboard (Deployment mta-app), reached through a local port-forward so no lab domain
or browser chrome appears in the picture.

Usage: kubectl -n mta-pipeline port-forward svc/mta-app 8501:8501   (in another terminal)
       python dashboard_shots.py [out_dir]                           (out_dir defaults to tugas_minggu11/screenshots)"""
import sys
from pathlib import Path

from PIL import Image, ImageChops
from playwright.sync_api import sync_playwright

OUT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[2] / "screenshots"
OUT.mkdir(parents=True, exist_ok=True)
TABS = {"Ringkasan": "22_dashboard_ringkasan.png", "Pipeline": "23_dashboard_pipeline.png"}


def trim(path: Path, margin: int = 40) -> None:
    """Crops the white page padding around the content, keeping a small margin."""
    im = Image.open(path).convert("RGB")
    mask = ImageChops.difference(im, Image.new("RGB", im.size, "white")).convert("L").point(lambda v: 255 if v > 8 else 0)
    left, top, right, bottom = mask.getbbox()
    im.crop((max(left - margin, 0), max(top - margin, 0), min(right + margin, im.width),
             min(bottom + margin, im.height))).save(path, optimize=True)

with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="chrome")
    page = browser.new_page(viewport={"width": 1400, "height": 1600}, device_scale_factor=2, color_scheme="light")
    page.goto("http://localhost:8501/?sumber=elt")  # data source: the week 11 ELT notebook (schema elt)
    page.get_by_text("Data terakhir").first.wait_for(timeout=60000)
    page.add_style_tag(content="header, [data-testid='stToolbar'], [data-testid='stDecoration'] { display: none !important; }")
    for tab, name in TABS.items():
        page.get_by_role("tab", name=tab).click()
        panel = page.locator("[role='tabpanel']:visible")
        if tab == "Ringkasan":  # wait until the charts are drawn
            panel.locator(".js-plotly-plot").first.wait_for(timeout=90000)
        page.wait_for_timeout(4000)
        page.locator("[data-testid='stMainBlockContainer']").screenshot(path=str(OUT / name))
        trim(OUT / name)
        print("wrote", name)
    browser.close()
