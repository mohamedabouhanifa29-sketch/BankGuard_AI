from playwright.sync_api import sync_playwright
from pathlib import Path
import sys
import socket
import time
import requests

Path(".local").mkdir(exist_ok=True)
pw = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)[
    "ADMIN_PASSWORD"
]
S = "http://127.0.0.1:18088"
with socket.create_connection(("127.0.0.1", 18088)) as idle:
    idle.sendall(b"GET / HTTP/1.1\r\n")
    time.sleep(0.5)
    assert requests.get(S + "/health", timeout=5).status_code == 200
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    page = b.new_page(viewport={"width": 1550, "height": 2100})
    page.goto(S + "/login/")
    page.fill("#username", "admin")
    page.fill("#password", pw)
    page.locator("input[type=submit],button[type=submit]").first.click()
    page.wait_for_timeout(1500)
    captured = []

    def track(r):
        if "/api/v1/chart/data" in r.url and r.request.method == "POST":
            captured.append(r)

    page.on("response", track)
    sources = "--sources" in sys.argv
    pages = (
        range(1, 4)
        if sources
        else map(int, sys.argv[1:])
        if sys.argv[1:]
        else range(1, 7)
    )
    for i in pages:
        captured.clear()
        page.goto(S + f"/superset/dashboard/bankguard-{i}/", timeout=60000)
        page.wait_for_selector(".chart-container", timeout=60000)

        def verify(stage):
            expected = [7, 7, 7, 2, 3, 9][i - 1]
            page.wait_for_timeout(3000)
            page.wait_for_function(
                "(n)=>document.querySelectorAll('.chart-container').length===n",
                arg=expected,
                timeout=60000,
            )
            page.wait_for_timeout(2500)
            for _ in range(60):
                if not page.locator(".loading,.ant-spin-spinning").count():
                    break
                page.wait_for_timeout(1000)
            counts = []
            for r in captured:
                if r.status != 200:
                    raise AssertionError((i, stage, r.status))
                for row in r.json().get("result", []):
                    counts.append(row.get("rowcount"))
            print("réponses", counts, flush=True)
            captured.clear()
            body = page.locator("body").inner_text()
            assert page.locator(".chart-container").count() == expected
            assert not page.locator(".alert-danger,.ant-alert-error").count()
            assert "Timeout error" not in body and "Unexpected error" not in body
            if i == 6:
                assert ("6,362,620" if stage == "initial" else "532,909") in body
            if i == 2 and stage == "filter1":
                assert "655.00" in body
            print(i, stage, expected, flush=True)
            page.screenshot(path=f".local/page{i}-{stage}.png", full_page=True)

        verify("initial")
        if sources:
            page.locator(".ant-select-selector").nth(2 if i == 2 else 1).click()
            page.locator(".ant-select-dropdown:visible .ant-select-item-option").filter(
                has_text="live"
            ).first.click(timeout=15000)
            page.keyboard.press("Escape")
            page.get_by_role("button", name="Apply filters").click(timeout=5000)
            verify("live")
            if i == 1:
                import subprocess

                n = subprocess.check_output(
                    [
                        "docker",
                        "compose",
                        "exec",
                        "-T",
                        "db",
                        "psql",
                        "-U",
                        "postgres",
                        "-Atc",
                        "select count(*) from serving.fact_transactions where source='live'",
                    ],
                    text=True,
                )
                assert f"{int(n):,}" in page.locator("body").inner_text()
            continue
        for j in range(2 if i == 2 else 1):
            item = page.locator(".ant-select-selector").nth(j)
            item.click(timeout=10000)
            options = page.locator(
                ".ant-select-dropdown:visible .ant-select-item-option"
            )
            if j == 0:
                options = options.filter(
                    has_text={4: "RandomForestClassifier", 5: "stream"}.get(
                        i, "TRANSFER"
                    )
                )
            if j:
                options = options.filter(has_text="2000-01-01 00:00")
            options.first.click(timeout=15000)
            page.keyboard.press("Escape")
            page.get_by_role("button", name="Apply filters").click(timeout=5000)
            verify("filter" + str(j))
    b.close()
