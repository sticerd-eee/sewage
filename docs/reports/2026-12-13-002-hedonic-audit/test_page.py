"""Local-only offline smoke test. Uses the repository Python venv and browser cache."""
from pathlib import Path
from playwright.sync_api import sync_playwright
root=Path(__file__).resolve().parent
cache=root/"cache"
cache.mkdir(exist_ok=True)
with sync_playwright() as pw:
    browser=pw.chromium.launch(headless=True)
    ctx=browser.new_context(offline=True,viewport={"width":1320,"height":920})
    page=ctx.new_page()
    errors=[]
    page.on("pageerror",lambda e: errors.append(str(e)))
    page.on("request",lambda req: errors.append(req.url) if req.url.startswith("http") else None)
    page.goto(root.with_suffix(".html").as_uri())
    assert not errors,errors
    assert page.get_attribute("body","data-ready")=="yes"
    assert page.locator("section").count()==12
    assert page.locator("svg").count()==3
    assert page.locator("#baseline tbody tr").count()==7
    assert page.locator("#calibration tbody tr").count()==7
    assert page.locator("#eqTable tbody tr").count()==7
    assert page.locator("#annual tbody tr").count()==2
    assert page.locator("#geoCheck tbody tr").count()==6
    assert page.locator("#document").input_value()=="REPRODUCE.md"
    assert "run.sh" in page.locator("#methods").text_content()
    assert page.locator("#mcTable tbody tr").count()==10
    page.screenshot(path=cache/"desktop.png")
    page.locator("#time .panel").first.screenshot(path=cache/"forest.png")
    page.locator("#timeMarket").select_option("Rentals")
    assert "45,361" in page.locator("#baseline").inner_text()
    for control in page.locator("select:not(#dataset):not(#document)").all():
        if control.is_visible():
            control.select_option(index=control.locator("option").count()-1)
    assert page.locator("#mcTable tbody tr").count()==7
    assert page.locator("#tailTable tbody tr").count()==8
    for target in ["#time","#early","#influence","#bounds","#recovery","#signal"]:
        body=page.locator(target).inner_text()
        assert "NaN" not in body and "undefined" not in body, target
    assert not errors,errors
    page.locator("#dataset").select_option("regression")
    page.locator("#find").fill("Rentals")
    assert page.locator("#dataView tbody tr").count()==7
    with page.expect_download() as save:
        page.locator("#save").click()
    assert len(save.value.path().read_text().splitlines())==8
    page.locator("#dataset").select_option("tail_groups")
    page.locator("#next").click()
    assert "21" in page.locator("#rowCount").inner_text()
    page.locator("#prev").click()
    page.set_viewport_size({"width":390,"height":844})
    page.evaluate("window.scrollTo(0,0)")
    page.screenshot(path=cache/"mobile.png")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not errors,errors
    print("Offline HTML, filters, charts, aggregate export and mobile width passed.")
    browser.close()
