#!/usr/bin/env python3
"""
main.py - Master runner for Audius scripts.
"""

import os
import subprocess
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
_SRC = os.path.join(_HERE, "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)


# ==============================================================================
# CONFIGURATION
# ==============================================================================

# Toggle scripts on/off
RUN_LOGIN  = True
RUN_SIGNUP = True

# Toggle main.py logs (script logs will always print to console directly)
SHOW_MAIN_LOGS = True

# How long to wait between full cycles (in seconds)
SCAN_INTERVAL = 5 * 60 

# ==============================================================================


def _log(*args, **kwargs):
    if SHOW_MAIN_LOGS:
        print(*args, **kwargs)


def run_script(script_name: str):
    """Runs a script from the src/ folder as a separate process."""
    script_path = os.path.join(_SRC, script_name)
    if not os.path.exists(script_path):
        _log(f"[!] Error: {script_name} not found at {script_path}")
        return

    _log(f"\n{'='*60}")
    _log(f"[*] Starting {script_name}...")
    _log(f"{'='*60}\n")
    
    try:
        # We use subprocess.run so the script runs in its own process.
        # This outputs logs live to the console and prevents Playwright
        # event loop conflicts.
        subprocess.run([sys.executable, script_path], check=False)
        _log(f"\n[*] Finished {script_name}.")
    except KeyboardInterrupt:
        _log(f"\n[!] {script_name} interrupted by user.")
        raise
    except Exception as e:
        _log(f"\n[!] Exception while running {script_name}: {e}")


def main():
    if not RUN_LOGIN and not RUN_SIGNUP:
        print("[!] Both RUN_LOGIN and RUN_SIGNUP are set to False. Nothing to do.")
        return

    cycle = 0
    while True:
        cycle += 1
        _log(f"\n{'#'*60}")
        _log(f"[*] Starting Cycle {cycle}")
        _log(f"{'#'*60}")

        if RUN_SIGNUP:
            run_script("signup.py")

        if RUN_LOGIN:
            run_script("login.py")

        _log(f"\n[*] Cycle {cycle} complete. Waiting {SCAN_INTERVAL // 60} minutes...")
        
        try:
            time.sleep(SCAN_INTERVAL)
        except KeyboardInterrupt:
            print("\n[!] Stopped by user.")
            break


if __name__ == "__main__":
    main()