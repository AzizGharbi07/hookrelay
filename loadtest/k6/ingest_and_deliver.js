import http from "k6/http";
import { check, sleep } from "k6";

const API_URL = __ENV.HOOKRELAY_API_URL || "http://ingest-api:8080";
const SINK_URL = __ENV.HOOKRELAY_SINK_URL || "http://sink-sim:8081";
const API_KEY = __ENV.HOOKRELAY_API_KEY || "";

export const options = {
  scenarios: {
    sustained_ingest: {
      executor: "constant-vus",
      vus: 16,
      duration: "15s",
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<150"],
  },
};

export function setup() {
  http.post(`${SINK_URL}/reset`);
  const res = http.post(
    `${API_URL}/api/v1/endpoints`,
    JSON.stringify({
      url: `${SINK_URL}/webhook/ok`,
      max_retries: 3,
      timeout_ms: 3000,
    }),
    {
      headers: {
        Authorization: `Bearer ${API_KEY}`,
        "Content-Type": "application/json",
      },
    }
  );
  check(res, { "setup created endpoint": (r) => r.status === 201 });
  const body = res.json();
  return { endpointId: body.endpoint.id };
}

export default function (data) {
  const idem = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${API_URL}/api/v1/events`,
    JSON.stringify({
      endpoint_id: data.endpointId,
      event_type: "invoice.paid",
      payload: {
        vu: __VU,
        iter: __ITER,
        amount_cents: 4200,
        currency: "EUR",
      },
    }),
    {
      headers: {
        Authorization: `Bearer ${API_KEY}`,
        "Content-Type": "application/json",
        "Idempotency-Key": idem,
      },
    }
  );
  check(res, { "event accepted (202)": (r) => r.status === 202 });
}

export function teardown() {
  let stats = { received: 0, verified: 0, signature_failures: 0 };
  for (let i = 0; i < 20; i++) {
    const r = http.get(`${SINK_URL}/stats`);
    if (r.status === 200) {
      stats = r.json();
      if (stats.received > 0 && stats.verified === stats.received) {
        if (i >= 3) break;
      }
    }
    sleep(1);
  }
  console.log(
    `SINK_STATS received=${stats.received} verified=${stats.verified} sig_failures=${stats.signature_failures}`
  );
  if (stats.signature_failures > 0) {
    throw new Error(`Signature verification failures detected: ${stats.signature_failures}`);
  }
  if (stats.received < 1) {
    throw new Error("Expected sink-sim to receive delivered webhooks");
  }
}
