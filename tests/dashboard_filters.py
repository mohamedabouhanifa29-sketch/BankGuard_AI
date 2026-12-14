from playwright.sync_api import sync_playwright
from pathlib import Path

env = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)
Path(".local").mkdir(exist_ok=True)
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    page = b.new_page(viewport={"width": 1500, "height": 1900})
    page.goto("http://127.0.0.1:18088/login/")
    page.locator("#username").fill("admin")
    page.locator("#password").fill(env["ADMIN_PASSWORD"])
    page.locator("input[type=submit],button[type=submit]").first.click()
    page.wait_for_timeout(2000)
    for i in range(1, 7):
        page.goto(
            f"http://127.0.0.1:18088/superset/dashboard/bankguard-{i}/", timeout=60000
        )

        try:
            item = page.locator(".ant-select-selector").first
            item.wait_for(timeout=30000)
            item.click()
            val = {4: "RandomForestClassifier", 5: "stream"}.get(i, "TRANSFER")
            page.locator(".ant-select-item-option").filter(has_text=val).first.click(
                timeout=15000
            )
            page.keyboard.press("Escape")
            page.get_by_role("button", name="Apply filters").click(timeout=5000)
            page.wait_for_timeout(14000 if i == 6 else 4000)
            assert val in page.locator("body").inner_text()
            print(i, val)
            page.screenshot(path=f".local/filtered{i}.png", full_page=True)
        except Exception as exc:
            print(i, str(exc)[:280], page.locator("body").inner_text()[:220])
            page.screenshot(path=f".local/filtered{i}.png")
            raise
    b.close()
