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

package com.google.cloud.firestore.migration.load;

import com.google.cloud.Timestamp;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.FieldValue;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.WriteBatch;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class LagMonitor {

    private static final int CYCLE_COUNT = 10;
    private static final int DOCS_PER_CYCLE = 100;
    private static final int BATCH_SIZE = 100;

    public static void main(String[] args) throws Exception {
        String srcProject = System.getenv("SOURCE_PROJECT");
        String srcDatabaseId = System.getenv("SOURCE_DB");
        String dstProject = System.getenv("DEST_PROJECT");
        String dstDatabaseId = System.getenv("DEST_DB");
        String collectionName = System.getenv().getOrDefault("LAG_COLLECTION", "lag_metrics");

        if (isBlank(srcProject) || isBlank(srcDatabaseId) || isBlank(dstProject) || isBlank(dstDatabaseId)) {
            throw new IllegalStateException("SOURCE_PROJECT, SOURCE_DB, DEST_PROJECT, and DEST_DB must be set");
        }

        try (Firestore srcDb = FirestoreOptions.newBuilder()
                        .setProjectId(srcProject)
                        .setDatabaseId(srcDatabaseId)
                        .build()
                        .getService();
                Firestore dstDb = FirestoreOptions.newBuilder()
                        .setProjectId(dstProject)
                        .setDatabaseId(dstDatabaseId)
                        .build()
                        .getService()) {

            System.out.println("Starting Cyclic Lag Monitor (" + CYCLE_COUNT + " cycles of " + DOCS_PER_CYCLE + " docs each)...");

            List<Long> allLags = new ArrayList<>();

            for (int cycle = 0; cycle < CYCLE_COUNT; cycle++) {
                System.out.println("\n--- Starting Cycle " + (cycle + 1) + " ---");
                List<Long> cycleLags = runCycle(srcDb, dstDb, collectionName, cycle);
                allLags.addAll(cycleLags);
                printStats("Cycle " + (cycle + 1), cycleLags);
                if (cycle + 1 < CYCLE_COUNT) {
                    Thread.sleep(30_000);
                }
            }

            System.out.println("\n=== Final Aggregated Report ===");
            printStats("All Cycles", allLags);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static List<Long> runCycle(Firestore srcDb, Firestore dstDb, String collection, int cycleId) throws Exception {
        List<Long> lags = new ArrayList<>();
        List<String> expectedDocIds = new ArrayList<>(DOCS_PER_CYCLE);

        // 1. Write docs to Source in batches
        for (int i = 0; i < DOCS_PER_CYCLE; i += BATCH_SIZE) {
            WriteBatch batch = srcDb.batch();
            int end = Math.min(i + BATCH_SIZE, DOCS_PER_CYCLE);
            for (int j = i; j < end; j++) {
                String docId = String.format("lag-%d-%d", cycleId, j);
                expectedDocIds.add(docId);
                Map<String, Object> data = new HashMap<>();
                data.put("writtenAt", FieldValue.serverTimestamp());
                data.put("cycleId", cycleId);
                batch.set(srcDb.collection(collection).document(docId), data);
            }
            batch.commit().get();
        }

        System.out.println("Cycle " + cycleId + " writes complete. Polling destination via direct getAll...");

        // 2. Poll Destination using direct point lookups (works on both Standard and Enterprise with zero indexes)
        long startTime = System.currentTimeMillis();
        long timeout = 10L * 60 * 1000;
        Set<String> receivedDocs = new HashSet<>();

        while (receivedDocs.size() < DOCS_PER_CYCLE && (System.currentTimeMillis() - startTime) < timeout) {
            List<DocumentReference> pendingRefs = new ArrayList<>();
            for (String docId : expectedDocIds) {
                if (!receivedDocs.contains(docId)) {
                    pendingRefs.add(dstDb.collection(collection).document(docId));
                }
            }

            List<DocumentSnapshot> snapshots =
                    dstDb.getAll(pendingRefs.toArray(new DocumentReference[0])).get();
            for (DocumentSnapshot doc : snapshots) {
                if (!doc.exists()) {
                    continue;
                }
                String docId = doc.getId();
                if (receivedDocs.add(docId) && doc.contains("writtenAt")) {
                    Timestamp updateTime = doc.getUpdateTime();
                    Timestamp writeTime = doc.getTimestamp("writtenAt");
                    if (writeTime != null && updateTime != null) {
                        long updateMillis = updateTime.getSeconds() * 1000 + updateTime.getNanos() / 1_000_000;
                        long writeMillis = writeTime.getSeconds() * 1000 + writeTime.getNanos() / 1_000_000;
                        lags.add(Math.max(0L, updateMillis - writeMillis));
                    }
                }
            }

            if (receivedDocs.size() < DOCS_PER_CYCLE) {
                Thread.sleep(30_000);
            }
        }

        if (receivedDocs.size() < DOCS_PER_CYCLE) {
            System.err.println("Warning: Cycle " + cycleId + " timed out. Found " + receivedDocs.size() + " of " + DOCS_PER_CYCLE);
        }

        return lags;
    }

    private static void printStats(String label, List<Long> lags) {
        if (lags.isEmpty()) {
            System.out.println(label + ": No data points recorded.");
            return;
        }

        Collections.sort(lags);
        int size = lags.size();
        long p50 = lags.get(size / 2);
        long p90 = lags.get((int) (size * 0.9));
        long p99 = lags.get((int) (size * 0.99));
        long p100 = lags.get(size - 1);

        System.out.println(label + " Stats (ms):");
        System.out.println("  Count: " + size);
        System.out.println("  P50  : " + p50);
        System.out.println("  P90  : " + p90);
        System.out.println("  P99  : " + p99);
        System.out.println("  P100 : " + p100);
    }
}
