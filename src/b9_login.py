import asyncio
import os
import re
from datetime import datetime, timezone

from playwright.async_api import async_playwright

# Config

LOGIN_URL   = "https://sports.bet9ja.com/mobile/login"
ACCOUNT_URL = "https://sports.bet9ja.com/mobile/account"

# After a successful login the SPA redirects to /Mobile/ — that's our
# success signal. Case-insensitive, optional trailing slash.
SUCCESS_URL_PATTERN = re.compile(
    r"^https?://sports\.bet9ja\.com/Mobile/?$", re.IGNORECASE
)

USERNAME = "09120183273"
PASSWORD = "ogunjiofor99"

MOBILE_INPUT_SELECTOR   = 'input[placeholder="Mobile Number or Username"]'
PASSWORD_INPUT_SELECTOR = 'input[placeholder="Password"]'
LOGIN_BUTTON_SELECTOR   = 'button.btn.w-full.mt15'

# bk_login uses id=1, this script owns id=2 (bet_arb).
ROW_ID = 2

TIMEOUT         = 300_000
REDIRECT_TIMEOUT = 60_000


# DB Helpers

def _load_db_config():
    """Look for db.txt next to this script first, then in the parent
    directory — mirrors bk_login.py's lookup so both scripts find the
    same config regardless of layout."""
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


# Login

async def login() -> bool:
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(
            headless=False,
            args=["--no-sandbox", "--disable-setuid-sandbox"]
        )
        context = await browser.new_context(viewport={"width": 1500, "height": 900})
        page = await context.new_page()

        print("[b9] opening login page ...")
        await page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=TIMEOUT)

        print("[b9] filling login form ...")
        await page.fill(MOBILE_INPUT_SELECTOR, USERNAME, timeout=TIMEOUT)
        await page.fill(PASSWORD_INPUT_SELECTOR, PASSWORD, timeout=TIMEOUT)

        print("[b9] submitting login form ...")
        try:
            await page.click(LOGIN_BUTTON_SELECTOR, timeout=TIMEOUT)
        except Exception as e:
            print(f"[b9] failed     : could not click login button ({e})")
            await browser.close()
            return False

        # Success = the SPA redirects to /Mobile/
        print("[b9] waiting for redirect to /Mobile/ ...")
        try:
            await page.wait_for_url(SUCCESS_URL_PATTERN, timeout=REDIRECT_TIMEOUT)
        except Exception:
            print(f"[b9] failed     : not redirected to /Mobile/ "
                  f"(current: {page.url})")
            await browser.close()
            return False

        print("[b9] login succeeded — redirected to /Mobile/")

        # --- Visit the account page so auth cookies are fully flushed ---
        print("[b9] opening account page ...")
        try:
            await page.goto(ACCOUNT_URL, wait_until="domcontentloaded", timeout=TIMEOUT)
        except Exception as e:
            print(f"[b9] warning    : goto account page failed ({e}) — continuing")

        try:
            await page.wait_for_load_state("networkidle", timeout=TIMEOUT)
        except Exception:
            pass

        # --- Extract cookie ---
        cookies = await context.cookies()
        cookie  = "; ".join(f"{c['name']}={c['value']}" for c in cookies)

        if not cookie:
            await browser.close()
            print("[b9] failed     : no cookies captured")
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
            print(f"[b9] db error   : no bet_arb row with id={ROW_ID}")
            return False
        print(f"[b9] success    : cookie saved to bet_arb.id={ROW_ID}")
    except Exception as e:
        print(f"[b9] db error   : {e}")
        return False

    return True


if __name__ == "__main__":
    asyncio.run(login())
