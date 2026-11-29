import http from 'k6/http';
import { check } from 'k6';

export const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

const ORDER_BODY = {
  customerName: 'load-user',
  product: 'Laptop',
  quantity: 1,
  price: 999.99,
};

export function createOrder(scenario) {
  const payload = JSON.stringify({
    ...ORDER_BODY,
    customerName: `load-${__VU}-${__ITER}`,
  });
  const response = http.post(
    `${BASE_URL}/api/orders/createOrder?scenario=${scenario}`,
    payload,
    {
      headers: { 'Content-Type': 'application/json' },
      tags: { scenario },
    },
  );

  check(response, {
    'status is 200': (r) => r.status === 200,
    'body has id': (r) => {
      try {
        return JSON.parse(r.body).id !== undefined;
      } catch (error) {
        return false;
      }
    },
  });

  return response;
}
