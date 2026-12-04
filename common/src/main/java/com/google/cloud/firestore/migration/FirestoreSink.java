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

import com.google.api.gax.rpc.ServerStream;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.v1.ArrayValue;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.MapValue;
import com.google.firestore.v1.RollbackRequest;
import com.google.firestore.v1.TransactionOptions;
import com.google.firestore.v1.Value;
import com.google.firestore.v1.Write;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Writes migrated Firestore documents and deletes to a destination database using per-document
 * high-water-mark (HWM) transactions backed by a root {@code _ShadowJournal} collection.
 *
 * <p>Batch writes ({@link #processBatch(List)}) follow a three-stage pipelined design:
 *
 * <ol>
 *   <li>Deduplicate mutations targeting the same document path, keeping the highest {@code
 *       commitTime} and recording superseded duplicates as NOOPs.
 *   <li>Run a non-transactional {@code BatchGetDocuments} pre-filter on {@code _ShadowJournal} to
 *       drop already-synced NOOPs with zero transaction locks (safe because HWM is monotonic).
 *   <li>Execute each remaining document in its own isolated, concurrent 1-document read-write
 *       transaction using {@code BatchGetDocumentsRequest.new_transaction} (2 RTTs: read+begin,
 *       then commit/rollback).
 * </ol>
 */
public class FirestoreSink implements AutoCloseable {
  private static final Logger logger = Logger.getLogger(FirestoreSink.class.getName());

  static final int DEFAULT_MAX_CONCURRENCY = 32;
  static final int PREFILTER_BATCH_SIZE = 100;

  private final FirestoreClient client;
  private final MigrationMetrics metrics;
  private final String destDbPath;
  private final int maxConcurrency;
  private final ExecutorService executor;

  public FirestoreSink(
      FirestoreClient client, MigrationMetrics metrics, String destProject, String destDatabase) {
    this(client, metrics, destProject, destDatabase, DEFAULT_MAX_CONCURRENCY);
  }

  FirestoreSink(
      FirestoreClient client,
      MigrationMetrics metrics,
      String destProject,
      String destDatabase,
      int maxConcurrency) {
    this.client = client;
    this.metrics = metrics;
    this.destDbPath = "projects/" + destProject + "/databases/" + destDatabase;
    this.maxConcurrency = Math.max(1, maxConcurrency);
    this.executor = createDaemonExecutor(this.maxConcurrency);
  }

  private static ExecutorService createDaemonExecutor(int concurrency) {
    AtomicInteger threadNum = new AtomicInteger(1);
    ThreadFactory factory =
        r -> {
          Thread t = new Thread(r, "firestore-sink-tx-" + threadNum.getAndIncrement());
          t.setDaemon(true);
          return t;
        };
    return Executors.newFixedThreadPool(concurrency, factory);
  }

  @Override
  public void close() {
    executor.shutdownNow();
  }

  public static class Mutation {
    private final String fullPath;
    private final Timestamp commitTime;
    private final Document doc; // null for delete

    public Mutation(String fullPath, Timestamp commitTime, Document doc) {
      this.fullPath = fullPath;
      this.commitTime = commitTime;
      this.doc = doc;
    }

    public String getFullPath() {
      return fullPath;
    }

    public Timestamp getCommitTime() {
      return commitTime;
    }

    public Document getDoc() {
      return doc;
    }

    public boolean isDelete() {
      return doc == null;
    }
  }

  public void process(Document doc) {
    if (!doc.hasUpdateTime()) {
      throw new IllegalArgumentException("Document missing update_time: " + doc.getName());
    }
    com.google.protobuf.Timestamp updateTime = doc.getUpdateTime();
    Timestamp commitTime =
        Timestamp.ofTimeSecondsAndNanos(updateTime.getSeconds(), updateTime.getNanos());
    process(doc.getName(), commitTime, doc);
  }

  private static final class MutationOutcome {
    final MigrationMetrics.Operation operation;
    final long lagMillis;

    MutationOutcome(MigrationMetrics.Operation operation, long lagMillis) {
      this.operation = operation;
      this.lagMillis = lagMillis;
    }
  }

  private void recordOutcome(MutationOutcome outcome) {
    metrics.recordOperation(outcome.operation);
    if (outcome.lagMillis >= 0L) {
      metrics.recordLag(outcome.lagMillis);
    }
  }

  public void process(String fullPath, Timestamp commitTime, Document doc) {
    recordOutcome(processSingleMutation(new Mutation(fullPath, commitTime, doc)));
  }

  public void processBatch(List<Mutation> mutations) {
    if (mutations == null || mutations.isEmpty()) {
      return;
    }

    if (mutations.size() == 1) {
      recordOutcome(processSingleMutation(mutations.get(0)));
      return;
    }

    // 1. Deduplicate by canonical journal path, keeping the strictly highest commitTime.
    Map<String, Mutation> deduplicated = new LinkedHashMap<>();
    for (Mutation mut : mutations) {
      String journalPath = getJournalPath(mut.getFullPath());
      Mutation existing = deduplicated.get(journalPath);
      if (existing == null) {
        deduplicated.put(journalPath, mut);
      } else if (mut.getCommitTime().compareTo(existing.getCommitTime()) > 0) {
        metrics.recordOperation(noopOperation(existing));
        deduplicated.put(journalPath, mut);
      } else {
        metrics.recordOperation(noopOperation(mut));
      }
    }

    if (deduplicated.size() == 1) {
      recordOutcome(processSingleMutation(deduplicated.values().iterator().next()));
      return;
    }

    // 2. Non-transactional pre-filter on _ShadowJournal to drop monotonic NOOPs with zero locks.
    List<Mutation> candidates = preFilterNoops(deduplicated);
    if (candidates.isEmpty()) {
      return;
    }

    if (candidates.size() == 1 || maxConcurrency == 1) {
      for (Mutation candidate : candidates) {
        recordOutcome(processSingleMutation(candidate));
      }
      return;
    }

    // 3. Execute remaining documents concurrently, each in an isolated 1-doc transaction.
    // Record metrics on the calling thread after joining so thread-local metric sinks
    // (such as Apache Beam's MetricsEnvironment inside Dataflow DoFns) receive updates.
    List<CompletableFuture<MutationOutcome>> futures = new ArrayList<>(candidates.size());
    for (Mutation candidate : candidates) {
      futures.add(CompletableFuture.supplyAsync(() -> processSingleMutation(candidate), executor));
    }

    RuntimeException firstFailure = null;
    for (CompletableFuture<MutationOutcome> future : futures) {
      try {
        recordOutcome(future.join());
      } catch (CompletionException ce) {
        Throwable cause = ce.getCause();
        RuntimeException runtimeCause =
            cause instanceof RuntimeException ? (RuntimeException) cause : new RuntimeException(cause);
        if (firstFailure == null) {
          firstFailure = runtimeCause;
        } else {
          firstFailure.addSuppressed(runtimeCause);
        }
      }
    }

    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  private List<Mutation> preFilterNoops(Map<String, Mutation> journalToMutation) {
    List<String> journalPaths = new ArrayList<>(journalToMutation.keySet());
    Map<String, Timestamp> observedHwms = new HashMap<>();

    try {
      for (int i = 0; i < journalPaths.size(); i += PREFILTER_BATCH_SIZE) {
        int end = Math.min(i + PREFILTER_BATCH_SIZE, journalPaths.size());
        List<String> chunk = journalPaths.subList(i, end);

        BatchGetDocumentsRequest preFilterReq =
            BatchGetDocumentsRequest.newBuilder()
                .setDatabase(destDbPath)
                .addAllDocuments(chunk)
                .build();

        ServerStream<BatchGetDocumentsResponse> stream =
            client.batchGetDocumentsCallable().call(preFilterReq);
        boolean completed = false;
        try {
          for (BatchGetDocumentsResponse resp : stream) {
            if (resp.hasFound()) {
              Document journalDoc = resp.getFound();
              observedHwms.put(journalDoc.getName(), extractJournalHwm(journalDoc));
            }
          }
          completed = true;
        } finally {
          if (!completed) {
            stream.cancel();
          }
        }
      }
    } catch (IllegalStateException corruptJournal) {
      // Corrupt journal state must never be silently bypassed.
      throw corruptJournal;
    } catch (Exception e) {
      // Pre-filter is strictly an optimization; fall back to transactional path on transient error.
      logger.warning(
          "Non-transactional _ShadowJournal pre-filter failed; falling back to transactional path: "
              + e.getMessage());
      return new ArrayList<>(journalToMutation.values());
    }

    List<Mutation> remaining = new ArrayList<>();
    for (Map.Entry<String, Mutation> entry : journalToMutation.entrySet()) {
      String journalPath = entry.getKey();
      Mutation mut = entry.getValue();
      Timestamp existingHwm = observedHwms.get(journalPath);
      if (existingHwm != null && mut.getCommitTime().compareTo(existingHwm) <= 0) {
        metrics.recordOperation(noopOperation(mut));
      } else {
        remaining.add(mut);
      }
    }
    return remaining;
  }

  private MutationOutcome processSingleMutation(Mutation mut) {
    String fullPath = mut.getFullPath();
    String journalPath = getJournalPath(fullPath);
    String destFullPath = getDestFullPath(fullPath);
    Timestamp commitTime = mut.getCommitTime();

    return RetryHelper.runWithRetries(
        context -> {
          ByteString transactionId = null;
          boolean commitAttempted = false;
          try {
            TransactionOptions.ReadWrite.Builder readWriteBuilder =
                TransactionOptions.ReadWrite.newBuilder();
            if (context.getPreviousTransactionId() != null) {
              readWriteBuilder.setRetryTransaction(context.getPreviousTransactionId());
            }

            BatchGetDocumentsRequest getRequest =
                BatchGetDocumentsRequest.newBuilder()
                    .setDatabase(destDbPath)
                    .addDocuments(journalPath)
                    .setNewTransaction(
                        TransactionOptions.newBuilder()
                            .setReadWrite(readWriteBuilder.build())
                            .build())
                    .build();

            Timestamp existingHwm = null;
            ServerStream<BatchGetDocumentsResponse> stream =
                client.batchGetDocumentsCallable().call(getRequest);
            boolean streamCompleted = false;
            try {
              for (BatchGetDocumentsResponse resp : stream) {
                if (!resp.getTransaction().isEmpty()) {
                  transactionId = resp.getTransaction();
                }
                if (resp.hasFound()) {
                  existingHwm = extractJournalHwm(resp.getFound());
                }
              }
              streamCompleted = true;
            } finally {
              if (!streamCompleted) {
                stream.cancel();
              }
            }

            if (transactionId == null || transactionId.isEmpty()) {
              context.clearTransactionId();
              throw new IllegalStateException(
                  "BatchGetDocuments(new_transaction) did not return a transaction ID for "
                      + journalPath);
            }
            context.setTransactionId(transactionId);

            if (existingHwm == null || commitTime.compareTo(existingHwm) > 0) {
              CommitRequest.Builder commitBuilder =
                  CommitRequest.newBuilder()
                      .setDatabase(destDbPath)
                      .setTransaction(transactionId);

              MigrationMetrics.Operation op;
              if (mut.isDelete()) {
                commitBuilder.addWrites(Write.newBuilder().setDelete(destFullPath));
                op = MigrationMetrics.Operation.DELETE;
              } else {
                String sourceDocsPrefix = extractDocumentsPrefix(fullPath);
                String destDocsPrefix = destDbPath + "/documents/";
                Document destDoc =
                    rewriteDocumentForDestination(
                        mut.getDoc(), destFullPath, sourceDocsPrefix, destDocsPrefix);
                commitBuilder.addWrites(Write.newBuilder().setUpdate(destDoc));
                op = MigrationMetrics.Operation.WRITE;
              }

              Document journalDoc =
                  Document.newBuilder()
                      .setName(journalPath)
                      .putFields(
                          "hwm",
                          Value.newBuilder()
                              .setTimestampValue(
                                  com.google.protobuf.Timestamp.newBuilder()
                                      .setSeconds(commitTime.getSeconds())
                                      .setNanos(commitTime.getNanos())
                                      .build())
                              .build())
                      .build();
              commitBuilder.addWrites(Write.newBuilder().setUpdate(journalDoc));

              commitAttempted = true;
              CommitResponse commitResponse = client.commit(commitBuilder.build());

              // Return outcome strictly after commit succeeds; caller records on its own thread.
              long destCommitMillis = timestampToMillis(commitResponse.getCommitTime());
              long lagMillis = Math.max(0L, destCommitMillis - timestampToMillis(commitTime));
              logger.fine("Committed 1 document transaction for " + destFullPath);
              return new MutationOutcome(op, lagMillis);
            } else {
              client.rollback(
                  RollbackRequest.newBuilder()
                      .setDatabase(destDbPath)
                      .setTransaction(transactionId)
                      .build());
              logger.fine("Rolled back 1-doc NOOP transaction for " + destFullPath);
              return new MutationOutcome(noopOperation(mut), -1L);
            }
          } catch (Exception e) {
            if (!commitAttempted) {
              if (transactionId != null && !transactionId.isEmpty()) {
                try {
                  client.rollback(
                      RollbackRequest.newBuilder()
                          .setDatabase(destDbPath)
                          .setTransaction(transactionId)
                          .build());
                } catch (Exception re) {
                  logger.warning(
                      "Failed to rollback transaction after pre-commit failure: "
                          + re.getMessage());
                }
              } else {
                // Failed before receiving a new transaction handle; clear stale retry token.
                context.clearTransactionId();
              }
            }
            throw e;
          }
        },
        "document commit");
  }

  private static Timestamp extractJournalHwm(Document journalDoc) {
    Value hwmVal = journalDoc.getFieldsMap().get("hwm");
    if (hwmVal == null || !hwmVal.hasTimestampValue()) {
      throw new IllegalStateException(
          "Corrupt _ShadowJournal document missing timestamp field 'hwm': "
              + journalDoc.getName());
    }
    com.google.protobuf.Timestamp ts = hwmVal.getTimestampValue();
    return Timestamp.ofTimeSecondsAndNanos(ts.getSeconds(), ts.getNanos());
  }

  private static MigrationMetrics.Operation noopOperation(Mutation mut) {
    return mut.isDelete()
        ? MigrationMetrics.Operation.NOOP_DELETE
        : MigrationMetrics.Operation.NOOP_WRITE;
  }

  private String getJournalPath(String sourceFullPath) {
    return destDbPath + "/documents/_ShadowJournal/" + hashDocName(sourceFullPath);
  }

  private static int findRelativeDocumentPathStart(String sourceFullPath) {
    if (sourceFullPath == null || !sourceFullPath.startsWith("projects/")) {
      throw new IllegalArgumentException("Invalid document path: " + sourceFullPath);
    }
    int projectStart = "projects/".length();
    int slashAfterProject = sourceFullPath.indexOf('/', projectStart);
    if (slashAfterProject <= projectStart
        || !sourceFullPath.startsWith("/databases/", slashAfterProject)) {
      throw new IllegalArgumentException("Invalid document path: " + sourceFullPath);
    }
    int dbStart = slashAfterProject + "/databases/".length();
    int slashAfterDb = sourceFullPath.indexOf('/', dbStart);
    if (slashAfterDb <= dbStart || !sourceFullPath.startsWith("/documents/", slashAfterDb)) {
      throw new IllegalArgumentException("Invalid document path: " + sourceFullPath);
    }
    return slashAfterDb + "/documents/".length();
  }

  static String extractRelativeDocumentPath(String sourceFullPath) {
    return sourceFullPath.substring(findRelativeDocumentPathStart(sourceFullPath));
  }

  static String extractDocumentsPrefix(String sourceFullPath) {
    return sourceFullPath.substring(0, findRelativeDocumentPathStart(sourceFullPath));
  }

  public static boolean isShadowJournalDocument(String docName) {
    if (docName == null || !docName.startsWith("projects/")) {
      return false;
    }
    try {
      String rel = extractRelativeDocumentPath(docName);
      return rel.equals("_ShadowJournal") || rel.startsWith("_ShadowJournal/");
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  static Document rewriteDocumentForDestination(
      Document doc, String destFullPath, String sourceDocsPrefix, String destDocsPrefix) {
    Document.Builder builder = Document.newBuilder(doc).setName(destFullPath);
    if (sourceDocsPrefix.equals(destDocsPrefix)) {
      return builder.build();
    }
    for (Map.Entry<String, Value> entry : doc.getFieldsMap().entrySet()) {
      Value original = entry.getValue();
      Value rewritten = rewriteValueReferences(original, sourceDocsPrefix, destDocsPrefix);
      if (rewritten != original) {
        builder.putFields(entry.getKey(), rewritten);
      }
    }
    return builder.build();
  }

  private static Value rewriteValueReferences(
      Value value, String sourceDocsPrefix, String destDocsPrefix) {
    switch (value.getValueTypeCase()) {
      case REFERENCE_VALUE:
        {
          String ref = value.getReferenceValue();
          if (ref.startsWith(sourceDocsPrefix)) {
            return Value.newBuilder()
                .setReferenceValue(destDocsPrefix + ref.substring(sourceDocsPrefix.length()))
                .build();
          }
          return value;
        }
      case MAP_VALUE:
        {
          MapValue mapValue = value.getMapValue();
          MapValue.Builder mapBuilder = null;
          for (Map.Entry<String, Value> entry : mapValue.getFieldsMap().entrySet()) {
            Value original = entry.getValue();
            Value rewritten = rewriteValueReferences(original, sourceDocsPrefix, destDocsPrefix);
            if (rewritten != original) {
              if (mapBuilder == null) {
                mapBuilder = mapValue.toBuilder();
              }
              mapBuilder.putFields(entry.getKey(), rewritten);
            }
          }
          return mapBuilder == null
              ? value
              : Value.newBuilder().setMapValue(mapBuilder.build()).build();
        }
      case ARRAY_VALUE:
        {
          ArrayValue arrayValue = value.getArrayValue();
          ArrayValue.Builder arrayBuilder = null;
          int count = arrayValue.getValuesCount();
          for (int i = 0; i < count; i++) {
            Value original = arrayValue.getValues(i);
            Value rewritten = rewriteValueReferences(original, sourceDocsPrefix, destDocsPrefix);
            if (rewritten != original) {
              if (arrayBuilder == null) {
                arrayBuilder = arrayValue.toBuilder();
              }
              arrayBuilder.setValues(i, rewritten);
            }
          }
          return arrayBuilder == null
              ? value
              : Value.newBuilder().setArrayValue(arrayBuilder.build()).build();
        }
      default:
        return value;
    }
  }

  private String getDestFullPath(String sourceFullPath) {
    return destDbPath + "/documents/" + extractRelativeDocumentPath(sourceFullPath);
  }

  private long timestampToMillis(com.google.protobuf.Timestamp ts) {
    return (ts.getSeconds() * 1000) + (ts.getNanos() / 1_000_000);
  }

  private long timestampToMillis(Timestamp ts) {
    return (ts.getSeconds() * 1000) + (ts.getNanos() / 1_000_000);
  }

  /**
   * Computes a collision-resistant, Firestore-valid document ID from the canonical relative
   * document path so Eventarc and Dataflow always map to the same {@code _ShadowJournal} entry even
   * across project ID vs project number representations.
   */
  String hashDocName(String name) {
    String canonicalKey = extractRelativeDocumentPath(name);
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      byte[] hashValue = md.digest(canonicalKey.getBytes(StandardCharsets.UTF_8));
      return Base64.getUrlEncoder().withoutPadding().encodeToString(hashValue);
    } catch (NoSuchAlgorithmException e) {
      throw new RuntimeException("SHA-256 not found", e);
    }
  }
}
