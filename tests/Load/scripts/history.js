import { sleep } from 'k6';
import http from 'k6/http';

import ScenarioUtils from '../utils/scenarioUtils.js';
import Utils from '../utils/utils.js';

// Each iteration reads the two operations of the notification history that a client calls when it opens: the unread
// count and the first page (`limit=30`) of one owner. The publisher of the load-test stack (`load-test-publisher`)
// writes an event of type `load.test` for `load-user-a` every 100 ms, and the stack lets the history keep that type
// (`HISTORY_EVENT_TYPES=load.test:owner` in docker-compose.load_test.override.yml), so the owner has notifications
// to count and to list.
const scenarioName = 'history';
const owner = 'load-user-a';
// setup asks the unread count once a second, within the setup timeout of the kit (60 s).
const readinessAttempts = 45;

const utils = new Utils();
const scenarioUtils = new ScenarioUtils(utils, scenarioName);
const baseUrl = utils.getBaseHttpUrl();
const unreadCountUrl = `${baseUrl}/notifications/unread-count?userId=${owner}`;
const firstPageUrl = `${baseUrl}/notifications?userId=${owner}&limit=30`;

export const options = scenarioUtils.getOptions();

/**
 * Waits until the history holds at least one unread notification of the owner, so the start of the stack, of the
 * publisher and of the consumer stay out of the measured iterations.
 */
export function setup() {
  for (let attempt = 1; attempt <= readinessAttempts; attempt += 1) {
    const response = http.get(unreadCountUrl, { timeout: '1s' });
    if (response.status === 200 && response.json().unread > 0) {
      return;
    }
    sleep(1);
  }
  throw new Error(
    `the history held no notification of ${owner} within ${readinessAttempts} attempts`
  );
}

export default function history() {
  const unread = http.get(unreadCountUrl);
  utils.checkResponse(unread, 'unread count is status 200', res => res.status === 200);
  utils.checkResponse(unread, 'unread count has a number', res => {
    return Number.isInteger(res.json().unread);
  });

  const page = http.get(firstPageUrl);
  utils.checkResponse(page, 'first page is status 200', res => res.status === 200);
  utils.checkResponse(page, 'first page lists notifications', res => {
    const items = res.json().items;
    return Array.isArray(items) && items.length > 0 && items.length <= 30;
  });
}
