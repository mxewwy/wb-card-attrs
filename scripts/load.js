// Нагрузка сценария 21 на k6: 200 запросов в секунду 30 секунд, порог p95 20 мс.
// Запуск: make load; checks/cmd/check вызывает этот же скрипт, если k6 в PATH. APP задаёт адрес.
import http from 'k6/http';
import { check } from 'k6';

const app = __ENV.APP || 'http://localhost:8080';
const articles = Array.from({ length: 100 }, (_, i) => 30000101 + i);
const body = JSON.stringify({ articles: articles });
const params = { headers: { 'Content-Type': 'application/json' }, tags: { name: 'batch' } };

export const options = {
  scenarios: {
    batch: {
      executor: 'constant-arrival-rate',
      rate: 200,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 20,
      maxVUs: 64,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<=20'], // контракт, раздел 6, сценарий 21
    http_req_failed: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const r = http.post(app + '/v1/attrs/batch', body, params);
  check(r, { 'status 200': (x) => x.status === 200 });
}

// Одна строка с p95 вместо стандартного отчёта k6.
export function handleSummary(data) {
  const d = data.metrics.http_req_duration.values;
  const failed = data.metrics.http_req_failed.values.rate;
  const n = data.metrics.http_reqs.values.count;
  const line = `нагрузка: запросов ${n}, p95 ${d['p(95)'].toFixed(1)} мс, p99 ${d['p(99)'].toFixed(1)} мс, ошибок ${(failed * 100).toFixed(2)} %, порог p95 <= 20 мс\n`;
  return { stdout: line };
}
