"""Run explicitly on the isolated CI Compose project. Leaves one synthetic dead letter."""

import argparse
import time
from uuid import uuid4

import httpx
from dotenv import dotenv_values


def check_stack(env_file: str) -> None:
    env = dotenv_values(env_file)
    host = "http://127.0.0.1"
    with (
        httpx.Client(
            base_url=f"{host}:{int(env['API_PORT'])}",
            headers={"X-API-Key": env["API_KEY"], "Idempotency-Key": uuid4().hex},
            trust_env=False,
        ) as api,
        httpx.Client(base_url=f"{host}:{int(env.get('PROMETHEUS_PORT', 9090))}", trust_env=False) as prom,
        httpx.Client(
            base_url=f"{host}:{int(env.get('GRAFANA_PORT', 3000))}",
            auth=("admin", env["GRAFANA_ADMIN_PASSWORD"]),
            trust_env=False,
        ) as grafana,
    ):
        path = "/api/v1/payments"
        data = {"amount": "9999999999999999.99", "currency": "RUB", "webhook_url": "https://merchant.invalid/hook"}
        result = api.post(path, json=data)
        assert result.status_code == 202
        pid = result.json()["payment_id"]
        assert api.post(path, json=data).json()["payment_id"] == pid
        assert api.post(path, json=dict(data, amount="1.00")).status_code == 409

        def query(expr: str) -> list[float]:
            response = prom.get("/api/v1/query", params={"query": expr}).raise_for_status()
            return [float(item["value"][1]) for item in response.json()["data"]["result"]]

        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            payment = api.get(f"{path}/{pid}").raise_for_status().json()
            if (
                payment["processed_at"]
                and query("payments_worker_ready") == [1, 1]
                and query("payments_collection_up") == [1, 1, 1]
                and query('payments_webhooks{state="rejected"}') == [1]
                and query('ALERTS{alertname="PaymentsDeadLetters",alertstate="firing"}') == [1]
            ):
                break
            time.sleep(2)
        else:
            raise AssertionError("Expected two ready consumers and a firing DLQ alert")
        assert payment["amount"] == data["amount"] and payment["status"] in {"succeeded", "failed"}
        dashboard = grafana.get("/api/dashboards/uid/payments").raise_for_status().json()["dashboard"]
        assert dashboard["panels"]
        grafana.get("/api/datasources/uid/payments-prom/health").raise_for_status()
        for panel in dashboard["panels"]:
            for target in panel["targets"]:
                query(target["expr"])
        print("Payment, retry exhaustion, two workers, Prometheus alert and Grafana dashboard verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True)
    check_stack(parser.parse_args().env_file)
