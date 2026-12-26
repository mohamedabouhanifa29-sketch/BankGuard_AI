"""Contrôle interactif local sans journaliser les identifiants."""

from pathlib import Path

from playwright.sync_api import sync_playwright


def main():
    password = dict(
        line.split("=", 1)
        for line in Path(".env").read_text(encoding="utf8").splitlines()
        if "=" in line
    )["ADMIN_PASSWORD"]
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        for port, route, expected in [
            (13000, "/d/bankguard", "Événements Kafka cumulés"),
            (18080, "/home", "DAGs"),
            (15000, "/#/models", "BankGuard-test"),
        ]:
            page = browser.new_page()
            origin = f"http://127.0.0.1:{port}"
            if port != 15000:
                page.goto(origin + ("/login" if port == 13000 else "/login/"))
                page.locator('input[name="user"],input[name="username"]').first.fill(
                    "admin"
                )
                page.locator('input[type="password"]').first.fill(password)
                page.locator('button[type="submit"],input[type="submit"]').first.click()
                page.wait_for_url(lambda url: "/login" not in url)
            page.goto(origin + route)
            page.get_by_text(expected, exact=False).first.wait_for(timeout=45000)
            print(port, "OK", flush=True)
            page.close()
        browser.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit(type(error).__name__) from None
