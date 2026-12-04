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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.RollbackRequest;
import com.google.firestore.v1.Value;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class FirestoreSinkTest {

  @Mock private FirestoreClient client;
  @Mock private MigrationMetrics metrics;
  @Mock private CommitResponse commitResponse;

  @Mock
  private ServerStreamingCallable<BatchGetDocumentsRequest, BatchGetDocumentsResponse> callable;

  private FirestoreSink sink;
  private final AtomicInteger txCounter = new AtomicInteger(0);

  @Before
  public void setUp() {
    sink = new FirestoreSink(client, metrics, "test-project", "(default)", 4);

    com.google.protobuf.Timestamp commitTimestamp =
        com.google.protobuf.Timestamp.newBuilder().setSeconds(2000).build();
    lenient().when(client.commit(any(CommitRequest.class))).thenReturn(commitResponse);
    lenient().when(commitResponse.getCommitTime()).thenReturn(commitTimestamp);
    lenient().when(client.batchGetDocumentsCallable()).thenReturn(callable);
  }

  @After
  public void tearDown() {
    sink.close();
  }

  private Document createIncomingDoc(long seconds) {
    return Document.newBuilder()
        .setName("projects/test-project/databases/(default)/documents/test_data/doc1")
        .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(seconds).build())
        .build();
  }

  @SuppressWarnings("unchecked")
  private void mockJournalStore(Map<String, Long> journalPathToHwmSeconds) {
    lenient()
        .when(callable.call(any(BatchGetDocumentsRequest.class)))
        .thenAnswer(
            invocation -> {
              BatchGetDocumentsRequest req = invocation.getArgument(0);
              List<BatchGetDocumentsResponse> responses = new ArrayList<>();
              if (req.hasNewTransaction()) {
                ByteString txId = ByteString.copyFromUtf8("tx-" + txCounter.incrementAndGet());
                responses.add(BatchGetDocumentsResponse.newBuilder().setTransaction(txId).build());
              }
              for (String docPath : req.getDocumentsList()) {
                Long hwmSec = journalPathToHwmSeconds.get(docPath);
                if (hwmSec != null) {
                  Document journalDoc =
                      Document.newBuilder()
                          .setName(docPath)
                          .putFields(
                              "hwm",
                              Value.newBuilder()
                                  .setTimestampValue(
                                      com.google.protobuf.Timestamp.newBuilder()
                                          .setSeconds(hwmSec)
                                          .build())
                                  .build())
                          .build();
                  responses.add(BatchGetDocumentsResponse.newBuilder().setFound(journalDoc).build());
                } else {
                  responses.add(BatchGetDocumentsResponse.newBuilder().setMissing(docPath).build());
                }
              }
              ServerStream<BatchGetDocumentsResponse> stream = mock(ServerStream.class);
              when(stream.iterator()).thenReturn(responses.iterator());
              return stream;
            });
  }

  private void mockJournalResponse(boolean found, long seconds) {
    Map<String, Long> store = new HashMap<>();
    if (found) {
      String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
      String journalPath1 =
          "projects/test-project/databases/(default)/documents/_ShadowJournal/"
              + sink.hashDocName(path1);
      store.put(journalPath1, seconds);
    }
    mockJournalStore(store);
  }

  private FirestoreSink.Mutation toMutation(Document doc) {
    com.google.protobuf.Timestamp updateTime = doc.getUpdateTime();
    Timestamp commitTime =
        Timestamp.ofTimeSecondsAndNanos(updateTime.getSeconds(), updateTime.getNanos());
    return new FirestoreSink.Mutation(doc.getName(), commitTime, doc);
  }

  @Test
  public void testIncomingTimestampAfterExistingHwm_shouldWrite() {
    mockJournalResponse(true, 1000);
    Document doc = createIncomingDoc(1001);

    sink.process(doc);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitRequest = commitCaptor.getValue();
    assertEquals(2, commitRequest.getWritesCount());
    assertEquals(doc, commitRequest.getWrites(0).getUpdate());

    Value hwmVal = commitRequest.getWrites(1).getUpdate().getFieldsMap().get("hwm");
    assertEquals(1001, hwmVal.getTimestampValue().getSeconds());

    verify(metrics).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testIncomingTimestampBeforeExistingHwm_shouldSkip() {
    mockJournalResponse(true, 1000);
    Document doc = createIncomingDoc(999);

    sink.process(doc);

    verify(client, never()).commit(any(CommitRequest.class));
    verify(client).rollback(any(RollbackRequest.class));
    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
  }

  @Test
  public void testIncomingTimestampEqualsExistingHwm_shouldSkip() {
    mockJournalResponse(true, 1000);
    Document doc = createIncomingDoc(1000);

    sink.process(doc);

    verify(client, never()).commit(any(CommitRequest.class));
    verify(client).rollback(any(RollbackRequest.class));
    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
  }

  @Test
  public void testNoExistingHwm_shouldWrite_includingEpochZeroTimestamp() {
    mockJournalResponse(false, 0);
    Document doc = createIncomingDoc(0);

    sink.process(doc);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitRequest = commitCaptor.getValue();
    assertEquals(2, commitRequest.getWritesCount());
    assertEquals(doc, commitRequest.getWrites(0).getUpdate());

    verify(metrics).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testDelete_IncomingTimestampAfterExistingHwm_shouldDelete() {
    mockJournalResponse(true, 1000);
    String fullPath = "projects/test-project/databases/(default)/documents/test_data/doc1";
    Timestamp commitTime = Timestamp.ofTimeSecondsAndNanos(1001, 0);

    sink.process(fullPath, commitTime, null);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitRequest = commitCaptor.getValue();
    assertEquals(2, commitRequest.getWritesCount());
    assertEquals(fullPath, commitRequest.getWrites(0).getDelete());

    verify(metrics).recordOperation(MigrationMetrics.Operation.DELETE);
  }

  @Test
  public void testDelete_IncomingTimestampBeforeExistingHwm_shouldSkip() {
    mockJournalResponse(true, 1000);
    String fullPath = "projects/test-project/databases/(default)/documents/test_data/doc1";
    Timestamp commitTime = Timestamp.ofTimeSecondsAndNanos(999, 0);

    sink.process(fullPath, commitTime, null);

    verify(client, never()).commit(any(CommitRequest.class));
    verify(client).rollback(any(RollbackRequest.class));
    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_DELETE);
  }

  @Test
  public void testDelete_NoExistingHwm_shouldDelete() {
    mockJournalResponse(false, 0);
    String fullPath = "projects/test-project/databases/(default)/documents/test_data/doc1";
    Timestamp commitTime = Timestamp.ofTimeSecondsAndNanos(100, 0);

    sink.process(fullPath, commitTime, null);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitRequest = commitCaptor.getValue();
    assertEquals(2, commitRequest.getWritesCount());
    assertEquals(fullPath, commitRequest.getWrites(0).getDelete());

    verify(metrics).recordOperation(MigrationMetrics.Operation.DELETE);
  }

  @Test
  public void testBatch_allNeedUpdate_executesIsolated1DocTransactions() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    String path2 = "projects/test-project/databases/(default)/documents/test_data/doc2";
    String journalPath1 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path1);
    String journalPath2 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path2);

    Map<String, Long> store = new HashMap<>();
    store.put(journalPath1, 1000L);
    store.put(journalPath2, 2000L);
    mockJournalStore(store);

    Document doc1 =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1001).build())
            .build();
    Document doc2 =
        Document.newBuilder()
            .setName(path2)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(2001).build())
            .build();

    sink.processBatch(Arrays.asList(toMutation(doc1), toMutation(doc2)));

    // 1 non-transactional pre-filter BatchGet + 2 isolated 1-doc transactional BatchGets
    ArgumentCaptor<BatchGetDocumentsRequest> getCaptor =
        ArgumentCaptor.forClass(BatchGetDocumentsRequest.class);
    verify(callable, times(3)).call(getCaptor.capture());
    assertFalse("First BatchGet must be non-transactional pre-filter", getCaptor.getAllValues().get(0).hasNewTransaction());
    assertTrue(getCaptor.getAllValues().get(1).hasNewTransaction());
    assertTrue(getCaptor.getAllValues().get(2).hasNewTransaction());

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(2)).commit(commitCaptor.capture());

    Set<String> committedNames = new HashSet<>();
    for (CommitRequest req : commitCaptor.getAllValues()) {
      assertEquals("Each isolated 1-doc txn commits exactly 2 writes", 2, req.getWritesCount());
      committedNames.add(req.getWrites(0).getUpdate().getName());
    }
    assertEquals(new HashSet<>(Arrays.asList(path1, path2)), committedNames);
    verify(metrics, times(2)).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testBatch_someNeedUpdate_preFilterDropsNoopsWithoutTransaction() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    String path2 = "projects/test-project/databases/(default)/documents/test_data/doc2";
    String journalPath1 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path1);
    String journalPath2 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path2);

    Map<String, Long> store = new HashMap<>();
    store.put(journalPath1, 1000L);
    store.put(journalPath2, 2000L);
    mockJournalStore(store);

    Document doc1 =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1001).build())
            .build();
    Document doc2 =
        Document.newBuilder()
            .setName(path2)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1999).build())
            .build();

    sink.processBatch(Arrays.asList(toMutation(doc1), toMutation(doc2)));

    // 1 pre-filter + 1 transactional read for doc1 only (doc2 was dropped by pre-filter!)
    ArgumentCaptor<BatchGetDocumentsRequest> getCaptor =
        ArgumentCaptor.forClass(BatchGetDocumentsRequest.class);
    verify(callable, times(2)).call(getCaptor.capture());
    assertFalse(getCaptor.getAllValues().get(0).hasNewTransaction());
    assertTrue(getCaptor.getAllValues().get(1).hasNewTransaction());
    assertEquals(Collections.singletonList(journalPath1), getCaptor.getAllValues().get(1).getDocumentsList());

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(1)).commit(commitCaptor.capture());
    assertEquals(2, commitCaptor.getValue().getWritesCount());
    assertEquals(path1, commitCaptor.getValue().getWrites(0).getUpdate().getName());

    verify(client, never()).rollback(any(RollbackRequest.class));
    verify(metrics).recordOperation(MigrationMetrics.Operation.WRITE);
    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
  }

  @Test
  public void testBatch_noneNeedUpdate_preFilterDropsAllWithZeroTransactions() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    String path2 = "projects/test-project/databases/(default)/documents/test_data/doc2";
    String journalPath1 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path1);
    String journalPath2 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path2);

    Map<String, Long> store = new HashMap<>();
    store.put(journalPath1, 1000L);
    store.put(journalPath2, 2000L);
    mockJournalStore(store);

    Document doc1 =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(999).build())
            .build();
    Document doc2 =
        Document.newBuilder()
            .setName(path2)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1999).build())
            .build();

    sink.processBatch(Arrays.asList(toMutation(doc1), toMutation(doc2)));

    // Only the non-transactional pre-filter ran; zero transactions started/committed/rolled back.
    ArgumentCaptor<BatchGetDocumentsRequest> getCaptor =
        ArgumentCaptor.forClass(BatchGetDocumentsRequest.class);
    verify(callable, times(1)).call(getCaptor.capture());
    assertFalse(getCaptor.getValue().hasNewTransaction());
    verify(client, never()).commit(any(CommitRequest.class));
    verify(client, never()).rollback(any(RollbackRequest.class));
    verify(metrics, times(2)).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
  }

  @Test
  public void testBatch_duplicateDocumentPaths_deduplicatesKeepingHighestCommitTime() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    mockJournalStore(Collections.emptyMap());

    Document older =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(100).build())
            .putFields("v", Value.newBuilder().setStringValue("older").build())
            .build();
    Document newer =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(200).build())
            .putFields("v", Value.newBuilder().setStringValue("newer").build())
            .build();
    Document staleAfterNewer =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(150).build())
            .putFields("v", Value.newBuilder().setStringValue("stale").build())
            .build();

    sink.processBatch(
        Arrays.asList(toMutation(older), toMutation(newer), toMutation(staleAfterNewer)));

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(1)).commit(commitCaptor.capture());
    assertEquals(
        "newer",
        commitCaptor.getValue().getWrites(0).getUpdate().getFieldsOrThrow("v").getStringValue());
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.WRITE);
    verify(metrics, times(2)).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
  }

  @Test
  public void testBatch_variousFieldTypes_shouldWriteCorrectly() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    mockJournalStore(Collections.emptyMap());

    com.google.firestore.v1.MapValue nestedMap =
        com.google.firestore.v1.MapValue.newBuilder()
            .putFields("nested_string", Value.newBuilder().setStringValue("hello").build())
            .putFields("nested_int", Value.newBuilder().setIntegerValue(42).build())
            .build();

    com.google.firestore.v1.ArrayValue arrayVal =
        com.google.firestore.v1.ArrayValue.newBuilder()
            .addValues(Value.newBuilder().setStringValue("a").build())
            .addValues(Value.newBuilder().setStringValue("b").build())
            .build();

    Document doc1 =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(100).build())
            .putFields(
                "null_field",
                Value.newBuilder().setNullValue(com.google.protobuf.NullValue.NULL_VALUE).build())
            .putFields("bool_field", Value.newBuilder().setBooleanValue(true).build())
            .putFields("int_field", Value.newBuilder().setIntegerValue(123).build())
            .putFields("double_field", Value.newBuilder().setDoubleValue(3.14).build())
            .putFields("string_field", Value.newBuilder().setStringValue("test").build())
            .putFields(
                "timestamp_field",
                Value.newBuilder()
                    .setTimestampValue(
                        com.google.protobuf.Timestamp.newBuilder().setSeconds(1000).build())
                    .build())
            .putFields(
                "bytes_field",
                Value.newBuilder().setBytesValue(ByteString.copyFromUtf8("bytes")).build())
            .putFields(
                "ref_field",
                Value.newBuilder()
                    .setReferenceValue("projects/test-project/databases/(default)/documents/other/doc")
                    .build())
            .putFields(
                "geo_field",
                Value.newBuilder()
                    .setGeoPointValue(
                        com.google.type.LatLng.newBuilder()
                            .setLatitude(37.7)
                            .setLongitude(-122.4)
                            .build())
                    .build())
            .putFields("array_field", Value.newBuilder().setArrayValue(arrayVal).build())
            .putFields("map_field", Value.newBuilder().setMapValue(nestedMap).build())
            .build();

    sink.processBatch(Collections.singletonList(toMutation(doc1)));

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitRequest = commitCaptor.getValue();
    assertEquals(2, commitRequest.getWritesCount());

    Document committedDoc = commitRequest.getWrites(0).getUpdate();
    assertEquals(doc1, committedDoc);
  }

  @Test
  public void testRetryOnContention_passesRetryTransaction_skipsPostCommitRollback_recordsMetricsOnce() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    mockJournalStore(Collections.emptyMap());

    Document doc1 =
        Document.newBuilder()
            .setName(path1)
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(100).build())
            .build();

    CommitResponse okResponse =
        CommitResponse.newBuilder()
            .setCommitTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(200).build())
            .build();

    when(client.commit(any(CommitRequest.class)))
        .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("Contention!")))
        .thenReturn(okResponse);

    sink.processBatch(Collections.singletonList(toMutation(doc1)));

    ArgumentCaptor<BatchGetDocumentsRequest> getCaptor =
        ArgumentCaptor.forClass(BatchGetDocumentsRequest.class);
    verify(callable, times(2)).call(getCaptor.capture());
    assertTrue(getCaptor.getAllValues().get(0).getNewTransaction().getReadWrite().getRetryTransaction().isEmpty());
    assertEquals(
        ByteString.copyFromUtf8("tx-1"),
        getCaptor.getAllValues().get(1).getNewTransaction().getReadWrite().getRetryTransaction());

    verify(client, times(2)).commit(any(CommitRequest.class));
    // Must NOT call redundant rollback() after commit() already threw ABORTED.
    verify(client, never()).rollback(any(RollbackRequest.class));
    // Must emit metrics strictly once after commit succeeds.
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testHashDocName_usesCanonicalRelativePathAcrossSourceProjectFormats() {
    String withProjectId = "projects/my-project-id/databases/src-db/documents/users/u1/orders/o1";
    String withProjectNumber = "projects/123456789012/databases/src-db/documents/users/u1/orders/o1";
    assertEquals(sink.hashDocName(withProjectId), sink.hashDocName(withProjectNumber));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCorruptJournalMissingHwmField_failsFast() {
    String path1 = "projects/test-project/databases/(default)/documents/test_data/doc1";
    String journalPath1 =
        "projects/test-project/databases/(default)/documents/_ShadowJournal/"
            + sink.hashDocName(path1);

    Document corruptJournal = Document.newBuilder().setName(journalPath1).build();
    when(callable.call(any(BatchGetDocumentsRequest.class)))
        .thenAnswer(
            inv -> {
              ServerStream<BatchGetDocumentsResponse> stream = mock(ServerStream.class);
              when(stream.iterator())
                  .thenReturn(
                      Arrays.asList(
                              BatchGetDocumentsResponse.newBuilder()
                                  .setTransaction(ByteString.copyFromUtf8("tx-corrupt"))
                                  .build(),
                              BatchGetDocumentsResponse.newBuilder()
                                  .setFound(corruptJournal)
                                  .build())
                          .iterator());
              return stream;
            });

    try {
      sink.process(createIncomingDoc(100));
      fail("Expected IllegalStateException on corrupt _ShadowJournal entry");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getMessage().contains("Corrupt _ShadowJournal"));
    }
    verify(client, never()).commit(any(CommitRequest.class));
    verify(client, times(1)).rollback(any(RollbackRequest.class));
  }

  @Test
  public void testProcessBatch_concurrentTransactionsRecordMetricsOnCallingThread() {
    mockJournalStore(Collections.emptyMap());
    CommitResponse okResponse =
        CommitResponse.newBuilder()
            .setCommitTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(200).build())
            .build();
    when(client.commit(any(CommitRequest.class))).thenReturn(okResponse);

    Thread callerThread = Thread.currentThread();
    java.util.List<Thread> metricThreads =
        Collections.synchronizedList(new java.util.ArrayList<>());
    java.util.List<String> opThreads = Collections.synchronizedList(new java.util.ArrayList<>());

    MigrationMetrics threadCapturingMetrics =
        new MigrationMetrics() {
          @Override
          public void recordOperation(Operation op) {
            metricThreads.add(Thread.currentThread());
            opThreads.add(op.name() + "@" + Thread.currentThread().getName());
          }

          @Override
          public void recordLag(long lagMillis) {
            metricThreads.add(Thread.currentThread());
          }

          @Override
          public void recordPotentialLag(long lagMillis) {
            metricThreads.add(Thread.currentThread());
          }
        };

    try (FirestoreSink concurrentSink =
        new FirestoreSink(client, threadCapturingMetrics, "test-project", "(default)", 4)) {
      java.util.List<FirestoreSink.Mutation> batch = new java.util.ArrayList<>();
      for (int i = 0; i < 8; i++) {
        Document doc =
            Document.newBuilder()
                .setName("projects/test-project/databases/(default)/documents/items/doc-" + i)
                .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(100).build())
                .build();
        batch.add(toMutation(doc));
      }
      concurrentSink.processBatch(batch);
    }

    assertEquals(8, opThreads.size());
    assertEquals(16, metricThreads.size()); // 8 recordOperation + 8 recordLag
    for (Thread t : metricThreads) {
      assertEquals(
          "Beam thread-local MetricsEnvironment requires recording metrics on the calling thread",
          callerThread,
          t);
    }
  }
}
