# dags/update_status_shipment_thpost_dag.py (with ENV fallback for ASSET_TRACK_TOKEN)
from __future__ import annotations

from datetime import timedelta, datetime
import os
import pendulum
import requests
from dateutil import parser as dateparser

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

TZ = pendulum.timezone("Asia/Bangkok")
FINISH_CODES = {"501", "901"}
BATCH_SIZE = 100

def parse_thai_datetime(date_str: str):
    if not date_str:
        return None
    try:
        parts = date_str.split(" ")
        d, t = parts[0], parts[1] if len(parts) > 1 else "00:00:00"
        dd, mm, yyyy = d.split("/")
        yyyy_ce = int(yyyy) - 543
        return dateparser.parse(f"{yyyy_ce}-{mm}-{dd}T{t}")
    except Exception:
        return None

def be_to_ce_date(date_str: str, default: datetime.date | None = None) -> datetime.date:
    if not date_str:
        return default or datetime.utcnow().date()
    try:
        dd, mm, yyyy = date_str.split("/")
        yyyy_ce = int(yyyy) - 543
        return datetime(year=yyyy_ce, month=int(mm), day=int(dd)).date()
    except Exception:
        return default or datetime.utcnow().date()

with DAG(
    dag_id="update_status_shipment_thpost",
    description="Track & update Shipment statuses from Thailand Post daily at 06:00 (Asia/Bangkok)",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 10, 1, 6, 0, tz=TZ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
    },
    tags=["shipment", "thailand-post", "mssql", "daily"],
) as dag:

    start = EmptyOperator(task_id="start")
    done = EmptyOperator(task_id="done")

    @task
    def fetch_pending_tracking_nos() -> list[str]:
        hook = MsSqlHook(mssql_conn_id="mssql_shipment")
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT DISTINCT external_tracking_no FROM dbo.Shipment WHERE external_tracking_no IS NOT NULL")
                all_shipments = [row[0] for row in cur.fetchall()]
                if not all_shipments:
                    return []
                q_marks = ",".join(["%s"] * len(all_shipments))
                cur.execute(f"""
                    SELECT DISTINCT external_tracking_no
                    FROM dbo.StatusHistory
                    WHERE external_tracking_no IN ({q_marks})
                      AND status_code IN ('501','901')
                """, tuple(all_shipments))
                finished = {row[0] for row in cur.fetchall()}
                return [no for no in all_shipments if no not in finished]
        finally:
            conn.close()

    @task
    def get_access_token() -> str:
        token_candidate = Variable.get("ASSET_TRACK_TOKEN", default_var=None) \
            or os.getenv("AIRFLOW_VAR_ASSET_TRACK_TOKEN") \
            or os.getenv("ASSET_TRACK_TOKEN")
        if not token_candidate:
            raise ValueError("ASSET_TRACK_TOKEN is not set (neither Airflow Variable nor ENV).")
        auth_res = requests.post(
            "https://trackapi.thailandpost.co.th/post/api/v1/authenticate/token",
            headers={
                "Authorization": f"Token {token_candidate}",
                "Content-Type": "application/json",
            },
            timeout=20,
        )
        auth_res.raise_for_status()
        token = auth_res.json().get("token")
        if not token:
            raise RuntimeError("No access token in Thailand Post auth response")
        return token

    @task
    def track_and_update(pending_nos: list[str], access_token: str) -> dict:
        if not pending_nos:
            return {"message": "no pending", "count": 0, "data": []}

        hook = MsSqlHook(mssql_conn_id="mssql_shipment")
        results = []
        used_requests = 0
        daily_limit = 0
        remaining_requests = 0
        quota_date_ce = datetime.utcnow().date()

        for i in range(0, len(pending_nos), BATCH_SIZE):
            batch = pending_nos[i:i+BATCH_SIZE]
            track_res = requests.post(
                "https://trackapi.thailandpost.co.th/post/api/v1/track",
                headers={
                    "Authorization": f"Token {access_token}",
                    "Content-Type": "application/json",
                },
                json={"status": "all", "language": "TH", "barcode": batch},
                timeout=30,
            )
            track_res.raise_for_status()
            track_data = track_res.json()

            track_count = (track_data.get("response") or {}).get("track_count") or {}
            if track_count:
                used_requests = track_count.get("count_number", used_requests)
                daily_limit = track_count.get("track_count_limit", daily_limit or 1000)
                quota_date_ce = be_to_ce_date(track_count.get("track_date"), default=datetime.utcnow().date())
                remaining_requests = max(0, daily_limit - used_requests)

            items = (track_data.get("response") or {}).get("items") or {}

            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    q_marks = ",".join(["%s"] * len(batch))
                    cur.execute(f"""
                        SELECT external_tracking_no, LOWER(LTRIM(RTRIM(status_code))), LOWER(LTRIM(RTRIM(status_text)))
                        FROM dbo.StatusHistory WITH (NOLOCK)
                        WHERE external_tracking_no IN ({q_marks})
                    """, tuple(batch))
                    existing_map = {}
                    for ext_no, code, text in cur.fetchall():
                        existing_map.setdefault(ext_no, set()).add((code or "", text or ""))

                    for ext_no in batch:
                        statuses = items.get(ext_no) or []
                        statuses.sort(key=lambda s: parse_thai_datetime(s.get("status_date")) or datetime(1900,1,1))

                        pairs = existing_map.setdefault(ext_no, set())
                        inserted_count = 0
                        latest_inserted_id = None
                        latest_status = None
                        latest_recipient = None

                        if not statuses:
                            if ("001", "รอจัดส่ง") not in pairs:
                                cur.execute(
                                    """
                                    INSERT INTO dbo.StatusHistory(external_tracking_no, status_code, status_text, created_at)
                                    OUTPUT INSERTED.status_id
                                    VALUES (%s, %s, %s, GETDATE())
                                    """,
                                    (ext_no, "001", "รอจัดส่ง"),
                                )
                                latest_inserted_id = cur.fetchone()[0]
                                pairs.add(("001", "รอจัดส่ง"))
                                inserted_count = 1
                                latest_status = {"status": "001", "status_detail": "รอจัดส่ง", "status_date": None}
                        else:
                            for s in statuses:
                                code = (s.get("status") or "").strip()
                                detail = (s.get("status_detail") or "").strip()
                                recipient = (s.get("receiver_name") or "").strip()
                                created_at = parse_thai_datetime(s.get("status_date"))
                                norm = (code.lower(), detail.lower())
                                if norm in pairs:
                                    latest_status = s
                                    latest_recipient = recipient or latest_recipient
                                    continue
                                cur.execute(
                                    """
                                    INSERT INTO dbo.StatusHistory(external_tracking_no, status_code, status_text, created_at)
                                    OUTPUT INSERTED.status_id
                                    VALUES (%s, %s, %s, %s)
                                    """,
                                    (ext_no, code, detail, created_at),
                                )
                                latest_inserted_id = cur.fetchone()[0]
                                pairs.add(norm)
                                inserted_count += 1
                                latest_status = s
                                latest_recipient = recipient or latest_recipient

                        if latest_inserted_id is not None:
                            cur.execute(
                                """
                                UPDATE dbo.Shipment
                                SET status_id = %s,
                                    receiver_name = COALESCE(%s, receiver_name)
                                WHERE external_tracking_no = %s
                                """,
                                (latest_inserted_id, latest_recipient, ext_no),
                            )

                        if latest_status:
                            results.append({
                                "external_tracking_no": ext_no,
                                "status_code": latest_status.get("status"),
                                "status_text": latest_status.get("status_detail"),
                                "status_date": latest_status.get("status_date"),
                                "inserted_count": inserted_count,
                            })
                        else:
                            results.append({
                                "external_tracking_no": ext_no,
                                "status_text": "สถานะยังไม่มีการเปลี่ยนแปลง",
                                "inserted_count": inserted_count,
                            })
                conn.commit()
            finally:
                conn.close()

        hook2 = MsSqlHook(mssql_conn_id="mssql_shipment")
        conn2 = hook2.get_conn()
        try:
            with conn2.cursor() as cur2:
                cur2.execute(
                    """
                    UPDATE dbo.ThaiPostQuotaLog
                    SET used_requests = %s, daily_limit = %s, remaining_requests = %s
                    WHERE quota_date = %s
                    """,
                    (used_requests, daily_limit, remaining_requests, quota_date_ce),
                )
                if cur2.rowcount == 0:
                    cur2.execute(
                        """
                        INSERT INTO dbo.ThaiPostQuotaLog(quota_date, used_requests, daily_limit, remaining_requests)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (quota_date_ce, used_requests, daily_limit, remaining_requests),
                    )
            conn2.commit()
        finally:
            conn2.close()

        return {
            "message": "updated",
            "count": len(results),
            "quota": {
                "used_requests": used_requests,
                "daily_limit": daily_limit,
                "remaining_requests": remaining_requests,
                "quota_date_ce": quota_date_ce.isoformat(),
                "quota_date_th": f"{quota_date_ce.day}/{quota_date_ce.month}/{quota_date_ce.year + 543}",
            },
            "data": results,
        }

    pending = fetch_pending_tracking_nos()
    token = get_access_token()
    summary = track_and_update(pending, token)

    start >> pending >> token >> summary >> done
