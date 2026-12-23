import json
import os
import urllib.error
import urllib.parse
import urllib.request

HOST = os.environ.get(
    "DATABRICKS_HOST",
    "https://adb-7405609867279175.15.azuredatabricks.net",
).rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN", "")

# Flip to False only after verifying the printed DRY_RUN output
DRY_RUN = False

KEEP_BATCH_PIPELINE_ID = "51497e61-7e3a-474b-b324-b2dd62fac60d"
KEEP_STREAMING_PIPELINE_ID = "36eaa60a-5d92-4572-92ad-d5d05d87fdad"

TARGET_ALERT_NAMES = {
    "[dev] Maven Market - High Streaming Quarantine Rate (>10%)",
    "[dev] Maven Market - Data Freshness SLO Breach",
}
TARGET_DASHBOARD_NAME = "[dev] Maven Market - M-100 Sales & Profit"
TARGET_DASHBOARD_PARENT_ID = "1883794988284263"
TARGET_PIPELINE_NAMES = {
    "ldp_maven_batch_medallion_dev": KEEP_BATCH_PIPELINE_ID,
    "ldp_maven_streaming_medallion_dev": KEEP_STREAMING_PIPELINE_ID,
}


def api_req(method: str, path: str, body: dict | None = None):
    if not TOKEN:
        raise RuntimeError("Set DATABRICKS_TOKEN before running.")
    req = urllib.request.Request(
        f"{HOST}{path}",
        data=json.dumps(body).encode("utf-8") if body is not None else None,
        method=method,
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{method} {path} -> HTTP {e.code}: {e.read().decode('utf-8')}") from e


def cleanup_alerts():
    page_token = None
    while True:
        qs = "?page_size=100" + (f"&page_token={urllib.parse.quote(page_token)}" if page_token else "")
        res = api_req("GET", f"/api/2.0/alerts{qs}")
        for a in res.get("alerts", []):
            name = a.get("display_name") or a.get("name")
            if name in TARGET_ALERT_NAMES:
                aid = a.get("id")
                print(f"[ALERT] {'WOULD DELETE' if DRY_RUN else 'DELETING'} id={aid} name={name!r}")
                if not DRY_RUN and aid:
                    api_req("DELETE", f"/api/2.0/alerts/{aid}")
        page_token = res.get("next_page_token")
        if not page_token:
            break


def cleanup_dashboards():
    page_token = None
    while True:
        qs = "?page_size=100" + (f"&page_token={urllib.parse.quote(page_token)}" if page_token else "")
        res = api_req("GET", f"/api/2.0/lakeview/dashboards{qs}")
        for d in res.get("dashboards", []):
            parent_id = str(d.get("parent_path", "")).rstrip("/").split("/")[-1]
            if d.get("display_name") == TARGET_DASHBOARD_NAME and (
                not TARGET_DASHBOARD_PARENT_ID or parent_id == TARGET_DASHBOARD_PARENT_ID
            ):
                did = d.get("dashboard_id")
                print(f"[DASHBOARD] {'WOULD TRASH' if DRY_RUN else 'TRASHING'} id={did} name={d.get('display_name')!r}")
                if not DRY_RUN and did:
                    api_req("DELETE", f"/api/2.0/lakeview/dashboards/{did}")
        page_token = res.get("next_page_token")
        if not page_token:
            break


def cleanup_duplicate_pipelines():
    page_token = None
    pipelines = []
    while True:
        qs = "?max_results=100" + (f"&page_token={urllib.parse.quote(page_token)}" if page_token else "")
        res = api_req("GET", f"/api/2.0/pipelines{qs}")
        pipelines.extend(res.get("statuses", []))
        page_token = res.get("next_page_token")
        if not page_token:
            break

    for p in pipelines:
        name = p.get("name")
        pid = p.get("pipeline_id")
        if name in TARGET_PIPELINE_NAMES and pid != TARGET_PIPELINE_NAMES[name]:
            print(f"[PIPELINE] {'WOULD DELETE' if DRY_RUN else 'DELETING'} duplicate id={pid} name={name!r}")
            if not DRY_RUN and pid:
                api_req("DELETE", f"/api/2.0/pipelines/{pid}")


if __name__ == "__main__":
    cleanup_alerts()
    cleanup_dashboards()
    cleanup_duplicate_pipelines()