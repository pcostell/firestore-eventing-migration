/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import http from 'k6/http';
import { sleep } from 'k6';
import execution from 'k6/execution';

const taskIndex = parseInt(__ENV.CLOUD_RUN_TASK_INDEX || '0', 10);
const taskCount = Math.max(1, parseInt(__ENV.CLOUD_RUN_TASK_COUNT || '1', 10));
const dryRun = __ENV.DRY_RUN === 'true';
const mode = __ENV.MODE || 'run'; // 'setup' or 'run'

const BATCH_SIZE = 100;
const TOTAL_DOCS = dryRun ? 10000 : 100000000;
const DOCS_PER_TASK = Math.ceil(TOTAL_DOCS / taskCount);

const qpsPerTask = Math.max(1, parseInt(__ENV.QPS_PER_TASK || (dryRun ? '100' : '250'), 10));
const batchesPerMinute = Math.max(1, Math.round((qpsPerTask * 60) / BATCH_SIZE));
const durationSeconds = mode === 'setup'
    ? Math.max(60, Math.ceil((DOCS_PER_TASK / qpsPerTask) * 2))
    : 604800; // 7 days for run

let scenario = {};

if (mode === 'setup') {
    scenario = {
        executor: 'constant-arrival-rate',
        rate: batchesPerMinute,
        timeUnit: '1m',
        duration: `${durationSeconds}s`,
        preAllocatedVUs: 150,
        maxVUs: 1000,
    };
} else {
    // Ramp proportionally from 20% -> 40% -> 80% -> 100% of configured qpsPerTask.
    const rate20 = Math.max(1, Math.round(batchesPerMinute * 0.2));
    const rate40 = Math.max(1, Math.round(batchesPerMinute * 0.4));
    const rate80 = Math.max(1, Math.round(batchesPerMinute * 0.8));

    scenario = {
        executor: 'ramping-arrival-rate',
        startRate: rate20,
        timeUnit: '1m',
        preAllocatedVUs: 50,
        maxVUs: 500,
        stages: [
            { target: rate20, duration: '300s' },
            { target: rate40, duration: '300s' },
            { target: rate80, duration: '300s' },
            { target: batchesPerMinute, duration: '300s' },
            { target: batchesPerMinute, duration: `${durationSeconds}s` },
        ],
    };
}

export const options = {
    scenarios: {
        load_test_scenario: scenario,
    },
    discardResponseBodies: true,
};

export function setup() {
    if (!__ENV.TARGET_URL) {
        throw new Error('TARGET_URL environment variable is required.');
    }
    return {};
}

const setupStart = taskIndex * DOCS_PER_TASK;
const insertBase = 100000000 + (taskIndex * 100000000);
const PRIME = 999983; // Coprime to 1M and 1k

let cachedToken = '';
let tokenFetchTime = 0;

function getAuthToken() {
    const jitter = Math.floor(Math.random() * 300000); // 5 min jitter
    if (cachedToken && (Date.now() - tokenFetchTime < 1800000 - jitter)) {
        return cachedToken;
    }
    const targetUrl = __ENV.TARGET_URL;
    for (let i = 0; i < 3; i++) {
        try {
            const res = http.get(
                'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity?audience=' + targetUrl,
                {
                    headers: { 'Metadata-Flavor': 'Google' },
                    responseType: 'text',
                }
            );
            if (res.status === 200 && res.body) {
                cachedToken = res.body.trim();
                tokenFetchTime = Date.now();
                return cachedToken;
            }
            console.log(`Failed to acquire identity token. Status: ${res.status}`);
            sleep(Math.pow(2, i));
        } catch (e) {
            console.log('Metadata server error: ' + e.message);
            sleep(Math.pow(2, i));
        }
    }
    if (cachedToken) {
        console.log('Warning: Failed to refresh token, using cached token.');
    }
    return cachedToken;
}

export default function () {
    const baseUrl = __ENV.TARGET_URL;
    if (!baseUrl) {
        throw new Error('TARGET_URL environment variable is required.');
    }

    const headers = { 'Content-Type': 'text/plain' };
    const token = getAuthToken();
    if (token) {
        headers['Authorization'] = 'Bearer ' + token;
    }

    let body = '';
    const iter = execution.scenario.iterationInTest;

    if (mode === 'setup') {
        // Assign strictly disjoint index ranges across all VUs using iterationInTest.
        const batchStart = iter * BATCH_SIZE;
        if (batchStart >= DOCS_PER_TASK) {
            console.log(`Task index ${taskIndex} assigned all ${DOCS_PER_TASK} docs. Aborting task.`);
            execution.test.abort(`Task completed all ${DOCS_PER_TASK} inserts successfully!`);
            return;
        }

        for (let i = 0; i < BATCH_SIZE; i++) {
            const idx = batchStart + i;
            if (idx >= DOCS_PER_TASK) {
                break;
            }
            const permutedIdx = (idx * PRIME) % DOCS_PER_TASK;
            const id = formatId(setupStart + permutedIdx);
            body += `${id}=insert\n`;
        }

        // Retry transient batch failures locally inside this iteration so no slice is skipped.
        const maxAttempts = 5;
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
            const res = http.post(baseUrl, body, { headers: headers });
            if (res.status === 200) {
                return;
            }
            console.log(`Task ${taskIndex} setup slice ${batchStart} failed (status ${res.status}), attempt ${attempt}/${maxAttempts}`);
            if (attempt < maxAttempts) {
                sleep(Math.pow(2, attempt - 1));
            }
        }
        return;
    }

    // Live run mode: use globally unique per-iteration offsets so concurrent VUs never collide.
    const liveInsertOffset = iter * BATCH_SIZE;
    const seenInBatch = new Set();
    for (let i = 0; i < BATCH_SIZE; i++) {
        let op = 'insert';
        let id = '';
        const rand = Math.random();
        if (rand < 0.40) {
            op = 'insert';
            id = formatId(insertBase + liveInsertOffset + i);
        } else if (rand < 0.70) {
            op = 'update';
            id = pickRandomId(liveInsertOffset);
        } else {
            op = 'delete';
            id = pickRandomId(liveInsertOffset);
        }
        if (seenInBatch.has(id)) {
            continue;
        }
        seenInBatch.add(id);
        body += `${id}=${op}\n`;
    }

    if (body === '') {
        return;
    }

    const res = http.post(baseUrl, body, { headers: headers });
    if (res.status !== 200) {
        console.log(`Live request failed with status ${res.status}.`);
    }
}

function formatId(idx) {
    return 'load-' + String(idx).padStart(10, '0');
}

function pickRandomId(insertedSoFar) {
    const totalLocalPool = DOCS_PER_TASK + insertedSoFar;
    const randIdx = Math.floor(Math.random() * totalLocalPool);

    if (randIdx < DOCS_PER_TASK) {
        return formatId(setupStart + randIdx);
    }
    return formatId(insertBase + (randIdx - DOCS_PER_TASK));
}
