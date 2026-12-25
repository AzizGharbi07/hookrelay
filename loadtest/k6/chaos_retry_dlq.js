import http from "k6/http";
import { check, sleep } from "k6";

const API_URL = __ENV.HOOKRELAY_API_URL || "http://ingest-api:8080";
const SINK_URL = __ENV.HOOKRELAY_SINK_URL || "http://sink-sim:8081";
const API_KEY = __ENV.HOOKRELAY_API_KEY || "";

export const options = {
  scenarios: {
    chaos_burst: {
      executor: "constant-vus",
      vus: 8,
      duration: "8s",
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<200"],
  },
};

function createEndpoint(url, maxRetries) {
  const res = http.post(
    `${API_URL}/api/v1/endpoints`,
    JSON.stringify({ url, max_retries: maxRetries, timeout_ms: 2000 }),
    {
      headers: {
        Authorization: `Bearer ${API_KEY}`,
        "Content-Type": "application/json",
      },
    }
  );
  check(res, { "chaos endpoint created": (r) => r.status === 201 });
  return res.json().endpoint.id;
}

export function setup() {
  return {
    flakyId: createEndpoint(`${SINK_URL}/webhook/flaky?fail_rate=0.5`, 3),
    failId: createEndpoint(`${SINK_URL}/webhook/fail?status=500`, 2),
  };
}

export default function (data) {
  const target = __ITER % 2 === 0 ? data.flakyId : data.failId;
  const res = http.post(
    `${API_URL}/api/v1/events`,
    JSON.stringify({
      endpoint_id: target,
      event_type: "chaos.event",
      payload: { vu: __VU, iter: __ITER },
    }),
    {
      headers: {
        Authorization: `Bearer ${API_KEY}`,
        "Content-Type": "application/json",
        "Idempotency-Key": `chaos-${__VU}-${__ITER}-${Date.now()}`,
      },
    }
  );
  check(res, { "ingest resilient (202)": (r) => r.status === 202 });
  sleep(0.05);
}

export function teardown(data) {
  sleep(5);
  const dlqRes = http.get(`${API_URL}/api/v1/dlq?only_unreplayed=true&limit=100`, {
    headers: { Authorization: `Bearer ${API_KEY}` },
  });
  const entries = dlqRes.status === 200 ? dlqRes.json().entries || [] : [];
  const replayRes = http.post(
    `${API_URL}/api/v1/dlq/replay-bulk`,
    JSON.stringify({ endpoint_id: data.failId, limit: 20 }),
    {
      headers: {
        Authorization: `Bearer ${API_KEY}`,
        "Content-Type": "application/json",
      },
    }
  );
  const replayed = replayRes.status === 200 ? replayRes.json().replayed_count : 0;
  console.log(`CHAOS_SUMMARY dlq_unreplayed=${entries.length} replayed_bulk=${replayed}`);
}
