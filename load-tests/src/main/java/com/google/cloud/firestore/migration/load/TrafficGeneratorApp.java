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

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ResourceExhaustedException;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.WriteBatch;
import com.google.cloud.functions.HttpFunction;
import com.google.cloud.functions.HttpRequest;
import com.google.cloud.functions.HttpResponse;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;

public class TrafficGeneratorApp implements HttpFunction {

    static final int MAX_WRITE_BATCH_OPS = 500;
    private static final String STATIC_PAYLOAD = "A".repeat(1024);

    private final Firestore db;
    private final String collectionName;

    public TrafficGeneratorApp() {
        String project = System.getenv("SOURCE_PROJECT");
        String databaseId = System.getenv("SOURCE_DB");
        this.collectionName = System.getenv().getOrDefault("COLLECTION_NAME", "test_data");

        if (project == null || project.trim().isEmpty()
                || databaseId == null || databaseId.trim().isEmpty()) {
            throw new IllegalStateException("SOURCE_PROJECT and SOURCE_DB must be set");
        }

        this.db = FirestoreOptions.newBuilder()
                .setProjectId(project)
                .setDatabaseId(databaseId)
                .build()
                .getService();
    }

    // Visible for testing
    TrafficGeneratorApp(Firestore db, String collectionName) {
        this.db = db;
        this.collectionName = collectionName;
    }

    /**
     * Parses line-separated {@code docId=op} lines and deduplicates repeated document IDs within a
     * single request (keeping the last operation per document ID so a single Firestore {@code
     * WriteBatch} never contains duplicate mutations for the same document).
     */
    static LinkedHashMap<String, String> parseAndDeduplicateOperations(String body) {
        LinkedHashMap<String, String> opsByDocId = new LinkedHashMap<>();
        String[] lines = body.split("\\r?\\n");
        for (String rawLine : lines) {
            String line = rawLine.trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("=", -1);
            if (parts.length != 2 || parts[0].isEmpty()) {
                throw new IllegalArgumentException("Invalid format in line: " + line);
            }
            String docId = parts[0];
            String op = parts[1];
            if (!"insert".equals(op) && !"update".equals(op) && !"delete".equals(op)) {
                throw new IllegalArgumentException("Invalid operation: " + op + " in line: " + line);
            }
            opsByDocId.put(docId, op);
        }
        return opsByDocId;
    }

    @Override
    public void service(HttpRequest request, HttpResponse response) throws IOException {
        StringBuilder sb = new StringBuilder();
        try (var reader = request.getReader()) {
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append("\n");
            }
        }
        String body = sb.toString().trim();

        if (body.isEmpty()) {
            response.setStatusCode(400);
            response.getWriter().write("Empty request body");
            return;
        }

        LinkedHashMap<String, String> opsByDocId;
        try {
            opsByDocId = parseAndDeduplicateOperations(body);
        } catch (IllegalArgumentException e) {
            response.setStatusCode(400);
            response.getWriter().write(e.getMessage());
            return;
        }

        if (opsByDocId.isEmpty()) {
            response.setStatusCode(400);
            response.getWriter().write("Empty request body");
            return;
        }

        Map<String, Object> data = new HashMap<>();
        data.put("stage", "load_test");
        data.put("time", System.currentTimeMillis());
        data.put("randomPayload", STATIC_PAYLOAD);

        List<Map.Entry<String, String>> entries = new ArrayList<>(opsByDocId.entrySet());
        int totalOps = entries.size();

        for (int start = 0; start < totalOps; start += MAX_WRITE_BATCH_OPS) {
            int end = Math.min(start + MAX_WRITE_BATCH_OPS, totalOps);
            WriteBatch batch = db.batch();
            for (int i = start; i < end; i++) {
                Map.Entry<String, String> entry = entries.get(i);
                String docId = entry.getKey();
                String op = entry.getValue();
                if ("delete".equals(op)) {
                    batch.delete(db.collection(collectionName).document(docId));
                } else {
                    batch.set(db.collection(collectionName).document(docId), data);
                }
            }

            if (!commitBatchWithRetries(batch, response)) {
                return;
            }
        }

        response.setStatusCode(200);
        response.getWriter().write("OK processed " + totalOps + " operations");
    }

    private boolean commitBatchWithRetries(WriteBatch batch, HttpResponse response) throws IOException {
        int maxRetries = 5;
        long baseDelayMs = 1000;
        int retries = 0;

        while (true) {
            try {
                batch.commit().get();
                return true;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                response.setStatusCode(500);
                response.getWriter().write("Interrupted while committing to Firestore: " + ie.getMessage());
                return false;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                boolean shouldRetry = false;
                if (cause instanceof ApiException) {
                    ApiException apiException = (ApiException) cause;
                    if (apiException.isRetryable() || apiException instanceof ResourceExhaustedException) {
                        shouldRetry = true;
                    }
                }

                if (shouldRetry && retries < maxRetries) {
                    retries++;
                    long delay = baseDelayMs * (1L << retries) + ThreadLocalRandom.current().nextLong(1000);
                    System.err.println("Retryable error writing to Firestore. Retrying in " + delay
                            + " ms (retry " + retries + "/" + maxRetries + ")... Error: " + cause.getMessage());
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        response.setStatusCode(500);
                        response.getWriter().write("Interrupted during retry backoff: " + ie.getMessage());
                        return false;
                    }
                } else {
                    System.err.println("ERROR writing to Firestore after " + retries + " retries: " + e.getMessage());
                    e.printStackTrace(System.err);
                    response.setStatusCode(500);
                    response.getWriter().write("Error writing to Firestore: " + e.getMessage());
                    return false;
                }
            }
        }
    }
}
