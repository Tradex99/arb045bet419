import asyncio
import os
from datetime import datetime, timezone

from playwright.async_api import async_playwright

# Config

HOME_URL       = "https://m.betking.com/en-ng"
SETTLED_URL    = "https://m.betking.com/en-ng/my-bets/sports/settled"
LOGIN_API_PATH = "/islands/_actions/login/"

USERNAME = "09120183273"
PASSWORD = "Edmond99@"

SIGN_IN_BUTTON_SELECTOR = 'button[data-testid="signInButton"]'
LOGIN_FORM_SELECTOR     = 'dialog[open] form[data-testid="signIn"]'
USERNAME_INPUT_SELECTOR = 'dialog[open] input[name="username"]'
PASSWORD_INPUT_SELECTOR = 'dialog[open] input[name="password"]'
SUBMIT_BUTTON_SELECTOR  = 'dialog[open] form[data-testid="signIn"] button[type="submit"]'
COOKIE_BANNER_SELECTOR  = '#cookiebanner'
COOKIE_ACCEPT_TEXT      = 'ACCEPT ALL COOKIES'

# Must match main.py's ROW_ID so both scripts read/write the same bet_arb row.
ROW_ID = 1

TIMEOUT = 300_000


# DB Helpers

def _load_db_config():
    """Look for db.txt next to this script first, then in the parent
    directory (betking/db.txt) — mirrors main.py's lookup so both
    scripts find the same config regardless of layout."""
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "db.txt"),
        os.path.join(os.path.dirname(here), "db.txt"),
    ]
    for path in candidates:
        if os.path.exists(path):
            config = {}
            with open(path, "r") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" in line:
                        k, _, v = line.partition("=")
                        config[k.strip()] = v.strip().strip('"')
            return config
    raise FileNotFoundError(f"db.txt not found in any of: {candidates}")


def _get_supabase():
    from supabase import create_client
    config = _load_db_config()
    return create_client(config["SUPABASE_URL"], config["SUPABASE_KEY"])


def _now_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


# Cookie consent

async def _accept_cookies(page, wait_ms: int = 0) -> bool:
    """Click the 'ACCEPT ALL COOKIES' consent button if it's shown.

    - wait_ms > 0 : wait up to that long for the button to appear
      (used right after page load while the dialog is still rendering).
    - wait_ms == 0: quick non-blocking visibility check (used before
      every click so we don't add latency when no dialog is present).

    Tries button role first, then link role, then any element whose
    text contains the label (handles divs with click handlers)."""
    locators = [
        page.get_by_role("button", name=COOKIE_ACCEPT_TEXT, exact=False),
        page.get_by_role("link",   name=COOKIE_ACCEPT_TEXT, exact=False),
        page.get_by_text(COOKIE_ACCEPT_TEXT, exact=False),
    ]
    for loc in locators:
        try:
            first = loc.first
            if wait_ms > 0:
                await first.wait_for(state="visible", timeout=wait_ms)
            elif not await first.is_visible():
                continue
            await first.click(timeout=5_000)
            print(f"[login] accepted cookies via '{COOKIE_ACCEPT_TEXT}' button")
            return True
        except Exception:
            continue
    return False


async def _strip_cookie_banner(page) -> None:
    """Last-resort fallback: if the banner is still covering the page
    and the accept button isn't clickable (e.g. text changed, or the
    click handler is broken), just remove it from the DOM outright."""
    try:
        await page.evaluate(
            "document.getElementById('cookiebanner')?.remove()"
        )
    except Exception:
        pass


async def _click(page, selector: str, timeout: int) -> None:
    """Before clicking anything, first check for the cookie-consent
    dialog and click 'ACCEPT ALL COOKIES' if present. Then strip any
    leftover banner from the DOM, then click the target. If the normal
    click still times out, retry once with force=True."""
    await _accept_cookies(page)             # quick check, no wait
    await _strip_cookie_banner(page)
    try:
        await page.click(selector, timeout=timeout)
    except Exception:
        await _accept_cookies(page)
        await _strip_cookie_banner(page)
        await page.click(selector, timeout=timeout, force=True)


# Login

async def login() -> bool:
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(
            headless=False,
            args=["--no-sandbox", "--disable-setuid-sandbox"]
        )
        # Original viewport — restored.
        context = await browser.new_context(viewport={"width": 1500, "height": 900})
        page = await context.new_page()

        print("[login] opening home page ...")
        await page.goto(HOME_URL, wait_until="domcontentloaded", timeout=TIMEOUT)

        # Give the consent dialog time to render, then accept it.
        print("[login] checking for cookie consent dialog ...")
        accepted = await _accept_cookies(page, wait_ms=5_000)
        if not accepted:
            print("[login] no consent dialog found (or already accepted) — continuing")

        print("[login] clicking sign-in button ...")
        await _click(page, SIGN_IN_BUTTON_SELECTOR, TIMEOUT)

        print("[login] waiting for login dialog ...")
        await page.wait_for_selector(LOGIN_FORM_SELECTOR, timeout=TIMEOUT)

        # Angular sometimes re-renders the consent banner when the login
        # dialog opens — re-check before interacting with the form.
        await _accept_cookies(page)

        await page.fill(USERNAME_INPUT_SELECTOR, USERNAME, timeout=TIMEOUT)
        await page.fill(PASSWORD_INPUT_SELECTOR, PASSWORD, timeout=TIMEOUT)

        try:
            async with page.expect_response(
                lambda r: LOGIN_API_PATH in r.url and r.request.method == "POST",
                timeout=TIMEOUT,
            ) as resp_info:
                print("[login] submitting login form ...")
                await _click(page, SUBMIT_BUTTON_SELECTOR, TIMEOUT)
            response = await resp_info.value
        except Exception as e:
            print(f"[login] failed     : login request err : {e}")
            await browser.close()
            return False

        if response.status != 200:
            print(f"[login] failed     : login request returned HTTP {response.status}")
            await browser.close()
            return False

        print("[login] login succeeded — waiting for page to finish loading ...")

        try:
            await page.wait_for_load_state("networkidle", timeout=TIMEOUT)
        except Exception:
            pass

        # --- Visit the settled bets page so its route is warmed up ---
        print("[login] opening settled bets page ...")
        try:
            await page.goto(
                SETTLED_URL, wait_until="domcontentloaded", timeout=TIMEOUT
            )
        except Exception as e:
            print(f"[login] warning    : goto settled page failed ({e}) — continuing")

        # Consent dialog may reappear on the new page.
        await _accept_cookies(page, wait_ms=3_000)

        try:
            await page.wait_for_load_state("networkidle", timeout=TIMEOUT)
        except Exception:
            pass

        # --- Extract cookie ---
        cookies = await context.cookies()
        cookie  = "; ".join(f"{c['name']}={c['value']}" for c in cookies)

        if not cookie:
            await browser.close()
            print("[login] failed     : no cookies captured")
            return False

        await browser.close()

    # --- Persist cookie to bet_arb ---
    update_data = {"cookie": cookie}

    try:
        sb = _get_supabase()
        res = (
            sb.table("bet_arb")
            .update(update_data)
            .eq("id", ROW_ID)
            .execute()
        )
        if not res.data:
            print(f"[login] db error   : no bet_arb row with id={ROW_ID}")
            return False
        print(f"[login] success    : cookie saved to bet_arb.id={ROW_ID}")
    except Exception as e:
        print(f"[login] db error   : {e}")
        return False

    return True


if __name__ == "__main__":
    asyncio.run(login())