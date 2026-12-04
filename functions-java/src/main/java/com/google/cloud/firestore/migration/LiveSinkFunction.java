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

package com.google.cloud.firestore.migration;

import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.cloud.functions.CloudEventsFunction;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.GetDocumentRequest;
import com.google.firestore.v1.Value;
import io.cloudevents.CloudEvent;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.logging.Logger;

/**
 * Cloud Functions Gen 2 Eventarc handler that replicates live Firestore mutations into the
 * destination database via {@link FirestoreSink}.
 *
 * <p>Requires {@code SYNC_START} to be explicitly configured either as {@code HOLD} (initial
 * trigger deployment phase before cutover sync begins; events are discarded as {@code
 * NOOP_TIMEDELAY}) or as an ISO-8601 instant (only events strictly after {@code SYNC_START} are
 * applied). If {@code SYNC_START} is missing or blank, the function fails closed so Eventarc
 * retries rather than silently dropping mutations.
 */
public class LiveSinkFunction implements CloudEventsFunction {
  private static final Logger logger = Logger.getLogger(LiveSinkFunction.class.getName());
  static final String SYNC_START_HOLD = "HOLD";
  static final String FIELDS_DROPPED_FIELD = "__fields_dropped__";

  private final FirestoreSink sink;
  private final FirestoreClient sourceClient;
  private final MigrationMetrics metrics;
  private final boolean holdMode;
  private final Instant syncStart;

  public LiveSinkFunction() {
    String destProject = System.getenv("DEST_PROJECT");
    String destDatabase = System.getenv("DEST_DB");
    String syncStartEnv = System.getenv("SYNC_START");

    if (destProject == null || destProject.trim().isEmpty()) {
      throw new IllegalStateException("DEST_PROJECT environment variable must be set");
    }
    if (destDatabase == null || destDatabase.trim().isEmpty()) {
      throw new IllegalStateException("DEST_DB environment variable must be set");
    }
    if (syncStartEnv == null || syncStartEnv.trim().isEmpty()) {
      throw new IllegalStateException(
          "SYNC_START environment variable must be set to 'HOLD' or an ISO-8601 timestamp");
    }

    this.metrics = new CloudFunctionMetrics("live", destProject);
    String trimmedSyncStart = syncStartEnv.trim();
    if (SYNC_START_HOLD.equalsIgnoreCase(trimmedSyncStart)) {
      this.holdMode = true;
      this.syncStart = null;
    } else {
      this.holdMode = false;
      try {
        this.syncStart = Instant.parse(trimmedSyncStart);
      } catch (Exception e) {
        logger.severe("Invalid SYNC_START environment variable: " + syncStartEnv);
        throw new IllegalStateException("Invalid SYNC_START format: " + syncStartEnv, e);
      }
    }

    try {
      // Single GAPIC FirestoreClient derives x-goog-request-params per RPC from
      // request.getName() (GetDocument) and request.getDatabase() (BatchGet/Commit/Rollback),
      // so one client cleanly handles both Source snapshot hydration and Destination writes.
      FirestoreClient client = FirestoreClient.create();
      this.sourceClient = client;
      this.sink = new FirestoreSink(client, metrics, destProject, destDatabase);
    } catch (IOException e) {
      throw new RuntimeException("Failed to create FirestoreClient", e);
    }
  }

  // Visible for testing
  LiveSinkFunction(FirestoreSink sink) {
    this(sink, null, new CloudFunctionMetrics("live", "test-project"), Instant.MIN.toString());
  }

  // Visible for testing
  LiveSinkFunction(FirestoreSink sink, MigrationMetrics metrics, String syncStartEnv) {
    this(sink, null, metrics, syncStartEnv);
  }

  // Visible for testing
  LiveSinkFunction(
      FirestoreSink sink,
      FirestoreClient sourceClient,
      MigrationMetrics metrics,
      String syncStartEnv) {
    this.sink = sink;
    this.sourceClient = sourceClient;
    this.metrics = metrics;
    if (syncStartEnv == null || syncStartEnv.trim().isEmpty()) {
      this.holdMode = false;
      this.syncStart = null;
    } else if (SYNC_START_HOLD.equalsIgnoreCase(syncStartEnv.trim())) {
      this.holdMode = true;
      this.syncStart = null;
    } else {
      this.holdMode = false;
      this.syncStart = Instant.parse(syncStartEnv.trim());
    }
  }

  @Override
  public void accept(CloudEvent event) throws Exception {
    logger.fine("Received event type: " + event.getType());

    OffsetDateTime odt = event.getTime();
    if (odt == null) {
      logger.severe("Fatal: CloudEvent time attribute is missing!");
      throw new IllegalArgumentException("CloudEvent time attribute is missing");
    }

    if (holdMode) {
      logger.fine("SYNC_START=HOLD. Discarding pre-sync event as NOOP_TIMEDELAY.");
      metrics.recordOperation(MigrationMetrics.Operation.NOOP_TIMEDELAY);
      return;
    }

    if (syncStart == null) {
      throw new IllegalStateException(
          "SYNC_START is not configured; failing closed to prevent silent event loss.");
    }

    Instant eventInstant = odt.toInstant();
    if (!eventInstant.isAfter(syncStart)) {
      logger.fine(
          "Event commit time "
              + eventInstant
              + " is not after SYNC_START "
              + syncStart
              + ". Discarding as NOOP_TIMEDELAY.");
      metrics.recordOperation(MigrationMetrics.Operation.NOOP_TIMEDELAY);
      return;
    }

    Timestamp commitTime = Timestamp.ofTimeSecondsAndNanos(odt.toEpochSecond(), odt.getNano());

    if (event.getData() == null) {
      throw new IllegalArgumentException("CloudEvent data payload is null");
    }

    byte[] dataBytes = event.getData().toBytes();
    com.google.events.cloud.firestore.v1.DocumentEventData documentEventData =
        com.google.events.cloud.firestore.v1.DocumentEventData.parseFrom(dataBytes);

    com.google.events.cloud.firestore.v1.Document originalDoc = documentEventData.getValue();

    if (originalDoc != null && !originalDoc.getName().isEmpty()) {
      String fullPath = originalDoc.getName();
      if (FirestoreSink.isShadowJournalDocument(fullPath)) {
        logger.fine("Skipping internal _ShadowJournal event: " + fullPath);
        return;
      }

      Document firestoreDoc = Document.parseFrom(originalDoc.toByteArray());
      if (hasFieldsDropped(firestoreDoc)) {
        logger.warning(
            "Eventarc dropped fields for oversized document; hydrating snapshot at commitTime "
                + commitTime
                + " for "
                + fullPath);
        firestoreDoc = hydrateDocumentAtCommitTime(fullPath, commitTime);
      }

      sink.process(fullPath, commitTime, firestoreDoc);
    } else {
      com.google.events.cloud.firestore.v1.Document oldDoc = documentEventData.getOldValue();
      if (oldDoc != null && !oldDoc.getName().isEmpty()) {
        String fullPath = oldDoc.getName();
        if (FirestoreSink.isShadowJournalDocument(fullPath)) {
          logger.fine("Skipping internal _ShadowJournal delete event: " + fullPath);
          return;
        }
        sink.process(fullPath, commitTime, null);
      } else {
        throw new IllegalArgumentException(
            "DocumentEventData contains neither value nor old_value");
      }
    }
  }

  static boolean hasFieldsDropped(Document doc) {
    Value marker = doc.getFieldsMap().get(FIELDS_DROPPED_FIELD);
    return marker != null && marker.getBooleanValue();
  }

  private Document hydrateDocumentAtCommitTime(String fullPath, Timestamp commitTime) {
    if (sourceClient == null) {
      throw new IllegalStateException(
          "Cannot hydrate __fields_dropped__ document without a configured source FirestoreClient: "
              + fullPath);
    }

    com.google.protobuf.Timestamp readTime =
        com.google.protobuf.Timestamp.newBuilder()
            .setSeconds(commitTime.getSeconds())
            .setNanos(commitTime.getNanos())
            .build();

    GetDocumentRequest request =
        GetDocumentRequest.newBuilder().setName(fullPath).setReadTime(readTime).build();

    Document hydrated =
        RetryHelper.runWithRetries(
            ctx -> sourceClient.getDocument(request), "hydrate dropped fields");

    if (hasFieldsDropped(hydrated)) {
      throw new IllegalStateException(
          "Hydrated document still contains __fields_dropped__ sentinel: " + fullPath);
    }
    return hydrated;
  }
}
