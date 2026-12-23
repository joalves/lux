"""The registry proxy of a Run with registry.access: served to a non-root
workload on its port and its socket, with the scope luxd sent. The grant is
of nothing, which needs no token: no AWS, no registry."""

from __future__ import annotations

import json

import pytest
import requests

from conftest import Lux, fake_agent

SOCKET = "/.lux/services/.registry.sock"


@pytest.fixture
def integration(env, lux):
    """The tenant's CLI as a service account with a registry integration."""
    def post(path: str, body: dict) -> dict:
        r = requests.post(env.luxd_url + path, json=body, headers={"Authorization": f"Bearer {lux.api_key}"}, timeout=10)
        assert r.status_code == 201, r.text
        return r.json()

    account = post("/v1/service-accounts", {"name": "ci", "role": "member"})
    key = post(f"/v1/service-accounts/{account['id']}/keys", {"name": "e2e"})
    env.stop_luxd()
    env.start_luxd(LUX_REGISTRY_PROVIDER="ecr", LUX_REGISTRY_HOST="123456789012.dkr.ecr.eu-west-1.amazonaws.com",
                   LUX_REGISTRY_ECR_REGION="eu-west-1", LUX_REGISTRY_INTEGRATIONS=json.dumps({"ci": {
                       "service_account_id": account["id"], "repo_prefix": "ci", "read": ["app/*"], "push": [],
                       "container_role_arn": "arn:aws:iam::123456789012:role/lux-registry-container"}}))
    yield Lux(env, key["apiKey"], lux.tenant_id)
    env.stop_luxd()
    env.start_luxd()


def test_a_non_root_workload_reads_the_proxys_status(integration, runners, hosts, fake_image):
    runners.start(hosts[0])
    # The scope comes after the start: wait for it on the port, then read the
    # socket with lux-fake's http command, which calls one named as a service's.
    prompt = "\n".join([
        "sh for i in $(seq 100); do wget -qO /tmp/status http://$LUX_REGISTRY/_lux/registry; "
        "grep -q '\"ready\":true' /tmp/status && break; sleep 0.3; done; (id -u; echo $LUX_REGISTRY; cat /tmp/status) > /tmp/seen",
        "http registry GET /_lux/registry",
        "echo done",
    ])
    spec = fake_agent(fake_image, prompt, registry={"access": {"read": [], "push": []}})
    spec["workload"]["command"] = ["env", f"LUX_SERVICE_REGISTRY=unix:{SOCKET}", "lux-fake"]
    run_id = integration.submit(spec)
    out = integration.wait_output(run_id, "done", timeout=120)
    status = '{"revision":0,"ready":true,"read":[],"push":[]}'
    assert "status 200" in out and status in out, out
    seen = integration.run("exec", run_id, "-T", "--", "cat", "/tmp/seen", input="").stdout
    assert seen.split() == ["1000", "127.0.0.1:40999", status], seen
    integration.run("terminate", run_id)
