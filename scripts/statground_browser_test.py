"""Optional offline browser checks. All resources are fulfilled locally or aborted."""

from playwright.sync_api import sync_playwright


def mobile(get, path):
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page(
                viewport={"width": 360, "height": 800},
                is_mobile=True,
                java_script_enabled=False,
            )
            origin = "https://www.statground.net"

            def local(route):
                if (
                    route.request.resource_type != "document"
                    or not route.request.url.startswith(origin + "/")
                ):
                    return route.abort()
                status, headers, body = get(route.request.url[len(origin) :])
                return route.fulfill(status=status, headers=headers, body=body)

            page.route("**/*", local)
            page.goto(origin + "/ko/editorial/")
            page.get_by_role("searchbox").fill("검증용")
            page.get_by_role("search").get_by_role("button").click()
            page.locator("[data-card] a").first.click()
            assert page.url == origin + path
            page.locator("progress").evaluate("(node)=>node.remove()")
            assert page.get_by_role("table").is_visible()
            assert "800 price KRW" in page.get_by_role("table").inner_text()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            page.locator("nav a[hreflang=en]").click()
            assert page.locator("h1").inner_text() == "Fixture"
            assert page.locator("html").get_attribute("lang") == "en"
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        finally:
            browser.close()
