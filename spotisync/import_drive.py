"""Import one existing rclone Google Drive connection into a running local app.

Usage: uv run python -m spotisync.import_drive gdrive-logan
Credentials travel only in the local JSON request body and are never printed.
"""

import argparse
import json
import subprocess
import sys

import requests


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("remote", help="Name of an existing Google Drive rclone remote")
    args = parser.parse_args()
    try:
        result = subprocess.run(["rclone", "config", "dump"], capture_output=True, text=True, check=True, timeout=10)
        remote = json.loads(result.stdout).get(args.remote.rstrip(":"), {})
        if remote.get("type") != "drive":
            raise ValueError("Choose an existing Google Drive rclone remote.")
        if not remote.get("client_id") or not remote.get("client_secret"):
            raise ValueError("This remote needs its own Google client ID and secret; the shared rclone client is being retired.")
        token = json.loads(remote.get("token", "{}"))
        # Copy only this remote's OAuth fields, never unrelated remotes or config.
        with requests.post("http://127.0.0.1:8000/api/drive/import", json={
            "client_id": remote["client_id"], "client_secret": remote["client_secret"],
            "token": {key: value for key, value in token.items() if isinstance(value, str)},
            "auto_sync": True}, timeout=(5, 120), allow_redirects=False) as response:
            if response.status_code != 200:
                raise ValueError("Drive import failed. Check SpotiSync connection status; no credentials were printed.")
            state = response.json()
            print(json.dumps({"connected": state["connected"], "username": state.get("username"),
                              "auto_sync": state["auto_sync"]}))
    except (OSError, ValueError, subprocess.SubprocessError, requests.RequestException):
        print("Could not import the Drive connection. Check the remote, app client credentials, and running SpotiSync service.", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
