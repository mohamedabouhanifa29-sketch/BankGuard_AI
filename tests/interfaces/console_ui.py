"""Recette locale de la console. --live envoie un lot et un rejeu réels."""

import sys
from pathlib import Path
from playwright.sync_api import sync_playwright

url = "http://127.0.0.1:3001"
pw = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)[
    "ADMIN_PASSWORD"
]
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    page = b.new_page(viewport={"width": 1440, "height": 1000})
    page.set_default_timeout(30000)
    errors = []
    page.on("pageerror", lambda e: errors.append(type(e).__name__))
    page.goto(url)
    page.locator("input[name=password]").fill(pw)
    page.locator("form button").click()
    page.locator(".stats").wait_for()

    def nav(i):
        page.locator("nav button").nth(i).click()

    def btn(name):
        page.get_by_role("button", name=name, exact=True).click()

    def snap(i):
        page.wait_for_timeout(850)
        page.screenshot(path=f".local/console-{i}.png", full_page=True)
        print(
            i,
            page.locator("h1").first.inner_text(),
            page.locator("canvas").count(),
            flush=True,
        )
        assert not page.locator(".error").count()

    def inspect_session():
        page.locator("main").get_by_role(
            "button", name="Transactions", exact=True
        ).click()
        page.locator("tbody tr").first.wait_for()
        page.locator(
            "select[aria-label='Toutes les sessions'] option:checked"
        ).first.wait_for(state="attached")
        assert page.get_by_label("Toutes les sessions").input_value()
        assert "Paiement" in page.locator("tbody tr").first.inner_text()
        page.locator("tbody tr").first.click()
        assert "Solde initial" in page.locator(".drawer").inner_text()

    if "--resume" in sys.argv:
        nav(1)
        inspect_session()
        b.close()
        sys.exit()
    if "--control" in sys.argv:
        nav(1)
        page.locator("input[type=number]").first.fill("25")
        page.locator("input[type=number]").last.fill("1")
        page.get_by_label("Scénario").select_option("normale")
        page.get_by_label("Tous les types").select_option("PAYMENT")
        btn("Démarrer")
        page.get_by_text("active ·", exact=False).first.wait_for()
        page.get_by_text("Dernière clé émise", exact=False).wait_for()
        assert (
            page.request.post(
                url + "/api/start",
                data={"rate": 10, "count": 1},
                headers={"Origin": url, "X-BankGuard": "1"},
            ).status
            == 409
        )
        btn("Arrêter")
        page.get_by_text("arrêtée ·", exact=False).wait_for(timeout=900000)
        snap("stop")
        inspect_session()
        b.close()
        sys.exit()
    if "--live" in sys.argv:
        nav(1)
        for action in ["Démarrer", "Rejouer"]:
            page.locator("input[type=number]").first.fill("8")
            with page.expect_response(
                lambda r: r.url.endswith("/api/start")
            ) as response:
                btn(action)
            assert response.value.ok
            page.get_by_text("active ·", exact=False).first.wait_for()
            page.get_by_text("Bilan de la session", exact=True).or_(
                page.locator(".error")
            ).first.wait_for(timeout=900000)
            snap(action)
            print(page.locator("main h2").inner_text(), flush=True)
        b.close()
        sys.exit()
    for i in range(10):
        nav(i)
        page.locator("main section").first.wait_for(timeout=90000)
        if i == 6:
            page.locator(".stats").wait_for(timeout=90000)
        snap(i)
        if i == 0:
            btn("Nouvelle simulation")
            page.get_by_label("Scénario").select_option("suspecte")
            nav(0)
            btn("Tout voir")
            nav(0)
            for name, opt in [
                ("Source", "test"),
                ("Tous les types", "TRANSFER"),
                ("Tous les risques", "LOW"),
            ]:
                page.get_by_label(name, exact=True).select_option(opt)
                page.wait_for_timeout(750)
            page.locator("input[type=date]").first.fill("2000-01-01")
            page.locator("input[type=date]").last.fill("2000-01-03")
            page.get_by_title("Réinitialiser").click()
            page.get_by_label("Source", exact=True).select_option("live")
            page.get_by_label("Granularité").select_option("day")
            page.get_by_title("Actualiser", exact=True).click()
            page.get_by_title("Changer de thème").click()
            snap("light")
            page.get_by_title("Changer de thème").click()
            page.get_by_label("Menu", exact=True).click()
            page.get_by_label("Menu", exact=True).click()
        if i in (2, 3):
            page.locator("tbody tr").first.click()
            page.locator(".drawer").wait_for()
            if i == 3:
                with page.expect_response(
                    lambda r: r.url.endswith("/api/review")
                ) as response:
                    btn("Enregistrer")
                assert response.value.ok
            else:
                page.locator(".drawer button").first.click()
            if i == 2:
                btn("Suivant")
                btn("Précédent")
                page.get_by_label("Tri", exact=True).select_option("amount")
                btn("Décroissant")
                page.locator("input[type=search]").fill("live-")
                with page.expect_download() as d:
                    page.locator('a[download],a[href*="export=true"]').first.click()
                assert d.value.suggested_filename == "bankguard.csv"
        if i == 4:
            page.get_by_label("Jeu de données").select_option("paysim")
            page.get_by_text("Forêt aléatoire · v1").first.wait_for()
        if i == 5:
            btn("Mode pédagogique")
            for action in page.locator(".route button").all():
                action.click()
        if i == 8:
            for a in page.locator("main a").all():
                with page.expect_popup() as opened:
                    a.click()
                popup = opened.value
                popup.wait_for_load_state("domcontentloaded")
                assert popup.url.startswith("http://127.0.0.1:")
                popup.close()
        if i == 9:
            for item in page.locator("summary").all():
                item.click()
    nav(0)
    page.locator(".stats").wait_for()
    page.set_viewport_size({"width": 390, "height": 844})
    page.get_by_label("Menu", exact=True).click()
    snap("mobile")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.get_by_title("Déconnexion").click()
    page.locator("form button").wait_for()
    assert not errors, errors
    b.close()
