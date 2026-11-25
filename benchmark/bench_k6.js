import http from 'k6/http';
import { check } from 'k6';

const PORTS = [8001, 8002, 8003];

export function setup() {
  for (const port of PORTS) {
    const res = http.get(`http://localhost:${port}/api/status`);
    if (res.status === 200 && res.json('role') === 'LEADER') {
      console.log(`==> Leader hiện tại ở cổng: ${port}`);
      return { leaderPort: port };
    }
  }
  throw new Error('Không tìm thấy leader! Hãy chắc chắn cụm VAFT đang chạy.');
}

export const options = {
  scenarios: {
    // 1. Test WRITE với 1, 8, 32 kết nối đồng thời
    write_c1: {
      executor: 'shared-iterations',
      vus: 1,
      iterations: 500,
      exec: 'writeTest',
      startTime: '0s',
      maxDuration: '30s',
    },
    write_c8: {
      executor: 'shared-iterations',
      vus: 8,
      iterations: 500,
      exec: 'writeTest',
      startTime: '5s',
      maxDuration: '30s',
    },
    write_c32: {
      executor: 'shared-iterations',
      vus: 32,
      iterations: 500,
      exec: 'writeTest',
      startTime: '10s',
      maxDuration: '30s',
    },
    // 2. Test READ với 1, 8, 32 kết nối đồng thời
    read_c1: {
      executor: 'shared-iterations',
      vus: 1,
      iterations: 2000,
      exec: 'readTest',
      startTime: '15s',
      maxDuration: '30s',
    },
    read_c8: {
      executor: 'shared-iterations',
      vus: 8,
      iterations: 2000,
      exec: 'readTest',
      startTime: '20s',
      maxDuration: '30s',
    },
    read_c32: {
      executor: 'shared-iterations',
      vus: 32,
      iterations: 2000,
      exec: 'readTest',
      startTime: '25s',
      maxDuration: '30s',
    },
  },
};

export function writeTest(data) {
  const key = `bench:${__VU}:${__ITER}`;
  const res = http.post(
    `http://localhost:${data.leaderPort}/api/command`,
    `SET ${key} v${__ITER}`
  );
  check(res, {
    'status is COMMITTED': (r) => r.status === 200 && r.json('status') === 'COMMITTED',
  });
}

export function readTest(data) {
  const res = http.get(`http://localhost:${data.leaderPort}/api/command?key=bench:1:1`);
  check(res, {
    'status is 200': (r) => r.status === 200,
  });
}