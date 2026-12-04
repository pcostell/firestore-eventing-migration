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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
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
import com.google.firestore.v1.Write;
import com.google.protobuf.ByteString;
import java.util.ArrayList;
import java.util.Arrays;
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
public class FirestoreSinkNestedSubcollectionsTest {

  private static final String SRC_PREFIX = "projects/src-project/databases/src-db/documents/";
  private static final String DEST_PROJECT = "dest-project";
  private static final String DEST_DB = "dest-db";
  private static final String DEST_PREFIX =
      "projects/" + DEST_PROJECT + "/databases/" + DEST_DB + "/documents/";

  @Mock private FirestoreClient client;
  @Mock private MigrationMetrics metrics;
  @Mock private CommitResponse commitResponse;

  @Mock
  private ServerStreamingCallable<BatchGetDocumentsRequest, BatchGetDocumentsResponse> callable;

  private FirestoreSink sink;
  private final AtomicInteger txCounter = new AtomicInteger(0);

  @Before
  public void setUp() {
    sink = new FirestoreSink(client, metrics, DEST_PROJECT, DEST_DB, 4);

    com.google.protobuf.Timestamp commitTimestamp =
        com.google.protobuf.Timestamp.newBuilder().setSeconds(5000).build();
    lenient().when(client.commit(any(CommitRequest.class))).thenReturn(commitResponse);
    lenient().when(commitResponse.getCommitTime()).thenReturn(commitTimestamp);
    lenient().when(client.batchGetDocumentsCallable()).thenReturn(callable);
  }

  @After
  public void tearDown() {
    sink.close();
  }

  private Document buildDoc(String fullPath, long seconds, String payload) {
    return Document.newBuilder()
        .setName(fullPath)
        .putFields("payload", Value.newBuilder().setStringValue(payload).build())
        .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(seconds).build())
        .build();
  }

  private FirestoreSink.Mutation writeMutation(Document doc) {
    com.google.protobuf.Timestamp ut = doc.getUpdateTime();
    return new FirestoreSink.Mutation(
        doc.getName(), Timestamp.ofTimeSecondsAndNanos(ut.getSeconds(), ut.getNanos()), doc);
  }

  @SuppressWarnings("unchecked")
  private void mockJournals(Map<String, Long> journalPathToHwmSeconds) {
    lenient()
        .when(callable.call(any(BatchGetDocumentsRequest.class)))
        .thenAnswer(
            invocation -> {
              BatchGetDocumentsRequest req = invocation.getArgument(0);
              List<BatchGetDocumentsResponse> responses = new ArrayList<>();
              if (req.hasNewTransaction()) {
                responses.add(
                    BatchGetDocumentsResponse.newBuilder()
                        .setTransaction(
                            ByteString.copyFromUtf8("nested-tx-" + txCounter.incrementAndGet()))
                        .build());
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

  private String journalPathFor(String sourceFullPath) {
    return DEST_PREFIX + "_ShadowJournal/" + sink.hashDocName(sourceFullPath);
  }

  @Test
  public void testDeeplyNestedPaths_levels1Through5_rewritesDestPathsAndPreservesFields() {
    List<String> relativePaths =
        Arrays.asList(
            "orgs/org1",
            "orgs/org1/depts/dept1",
            "orgs/org1/depts/dept1/teams/team1",
            "orgs/org1/depts/dept1/teams/team1/members/m1",
            "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1");

    List<FirestoreSink.Mutation> mutations = new ArrayList<>();
    Map<String, Long> journals = new HashMap<>();
    for (int i = 0; i < relativePaths.size(); i++) {
      String srcPath = SRC_PREFIX + relativePaths.get(i);
      Document doc = buildDoc(srcPath, 1000 + i, "depth-" + (i + 1));
      mutations.add(writeMutation(doc));
      journals.put(journalPathFor(srcPath), null);
    }
    mockJournals(journals);

    sink.processBatch(mutations);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(5)).commit(commitCaptor.capture());

    Map<String, CommitRequest> commitsByDocName = new HashMap<>();
    for (CommitRequest commitReq : commitCaptor.getAllValues()) {
      assertEquals(2, commitReq.getWritesCount());
      commitsByDocName.put(commitReq.getWrites(0).getUpdate().getName(), commitReq);
    }

    for (int i = 0; i < relativePaths.size(); i++) {
      String expectedDestPath = DEST_PREFIX + relativePaths.get(i);
      String expectedJournalPath = journalPathFor(SRC_PREFIX + relativePaths.get(i));

      CommitRequest commitReq = commitsByDocName.get(expectedDestPath);
      assertTrue("Missing commit for " + expectedDestPath, commitReq != null);

      Document writtenDoc = commitReq.getWrites(0).getUpdate();
      assertEquals(expectedDestPath, writtenDoc.getName());
      assertEquals("depth-" + (i + 1), writtenDoc.getFieldsMap().get("payload").getStringValue());

      Document writtenJournal = commitReq.getWrites(1).getUpdate();
      assertEquals(expectedJournalPath, writtenJournal.getName());
      assertEquals(
          1000 + i,
          writtenJournal.getFieldsMap().get("hwm").getTimestampValue().getSeconds());
    }

    verify(metrics, times(5)).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testVirtualParentDocument_writesLeafDirectlyWithoutAncestors() {
    String relativePath = "ghosts/nonexistent/subA/nonexistent2/subB/leaf1";
    String srcPath = SRC_PREFIX + relativePath;
    Document leaf = buildDoc(srcPath, 1200, "orphan-leaf");

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPathFor(srcPath), null);
    mockJournals(journals);

    sink.process(leaf);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest commitReq = commitCaptor.getValue();
    assertEquals(2, commitReq.getWritesCount());
    assertEquals(DEST_PREFIX + relativePath, commitReq.getWrites(0).getUpdate().getName());
    assertEquals(
        "orphan-leaf",
        commitReq.getWrites(0).getUpdate().getFieldsMap().get("payload").getStringValue());
    assertEquals(journalPathFor(srcPath), commitReq.getWrites(1).getUpdate().getName());
    verify(metrics).recordOperation(MigrationMetrics.Operation.WRITE);
  }

  @Test
  public void testSameCollectionIdAtMultipleDepths_distinctJournalHashesAndExactDestPaths() {
    String rel1 = "items/shared1";
    String rel2 = "users/u1/items/shared1";
    String rel3 = "users/u1/orders/o1/items/shared1";

    String src1 = SRC_PREFIX + rel1;
    String src2 = SRC_PREFIX + rel2;
    String src3 = SRC_PREFIX + rel3;

    String hash1 = sink.hashDocName(src1);
    String hash2 = sink.hashDocName(src2);
    String hash3 = sink.hashDocName(src3);

    Set<String> hashes = new HashSet<>(Arrays.asList(hash1, hash2, hash3));
    assertEquals(
        "Same collection ID at different depths must produce distinct journal hashes",
        3,
        hashes.size());
    assertNotEquals(hash1, hash2);
    assertNotEquals(hash2, hash3);

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPathFor(src1), null);
    journals.put(journalPathFor(src2), null);
    journals.put(journalPathFor(src3), null);
    mockJournals(journals);

    sink.processBatch(
        Arrays.asList(
            writeMutation(buildDoc(src1, 100, "d1")),
            writeMutation(buildDoc(src2, 200, "d2")),
            writeMutation(buildDoc(src3, 300, "d3"))));

    ArgumentCaptor<BatchGetDocumentsRequest> batchGetCaptor =
        ArgumentCaptor.forClass(BatchGetDocumentsRequest.class);
    verify(callable, times(4)).call(batchGetCaptor.capture()); // 1 pre-filter + 3 1-doc txns
    assertEquals(
        Arrays.asList(journalPathFor(src1), journalPathFor(src2), journalPathFor(src3)),
        batchGetCaptor.getAllValues().get(0).getDocumentsList());

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(3)).commit(commitCaptor.capture());
    Set<String> committedNames = new HashSet<>();
    for (CommitRequest commitReq : commitCaptor.getAllValues()) {
      assertEquals(2, commitReq.getWritesCount());
      committedNames.add(commitReq.getWrites(0).getUpdate().getName());
    }
    assertEquals(
        new HashSet<>(Arrays.asList(DEST_PREFIX + rel1, DEST_PREFIX + rel2, DEST_PREFIX + rel3)),
        committedNames);
  }

  @Test
  public void testNestedSubcollectionNamedDocuments_andDatabaseNamedDocuments_rewritesCleanly() {
    String nestedDocumentsSubcoll = SRC_PREFIX + "users/u1/documents/d1";
    String dbNamedDocuments =
        "projects/src-project/databases/documents/documents/users/u1/orders/o1";

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPathFor(nestedDocumentsSubcoll), null);
    journals.put(journalPathFor(dbNamedDocuments), null);
    mockJournals(journals);

    sink.processBatch(
        Arrays.asList(
            writeMutation(buildDoc(nestedDocumentsSubcoll, 100, "subcoll-documents")),
            writeMutation(buildDoc(dbNamedDocuments, 200, "db-documents"))));

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(2)).commit(commitCaptor.capture());
    Set<String> committedNames = new HashSet<>();
    for (CommitRequest commitReq : commitCaptor.getAllValues()) {
      assertEquals(2, commitReq.getWritesCount());
      committedNames.add(commitReq.getWrites(0).getUpdate().getName());
    }
    assertEquals(
        new HashSet<>(
            Arrays.asList(
                DEST_PREFIX + "users/u1/documents/d1", DEST_PREFIX + "users/u1/orders/o1")),
        committedNames);
  }

  @Test
  public void testDeleteAndTombstoneOnDeeplyNestedDoc_writesExactDeleteAndJournalHwm() {
    String relativePath = "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1";
    String srcPath = SRC_PREFIX + relativePath;
    String journalPath = journalPathFor(srcPath);

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPath, 1500L);
    mockJournals(journals);

    Timestamp deleteTime = Timestamp.ofTimeSecondsAndNanos(2500, 123000);
    sink.process(srcPath, deleteTime, null);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());
    CommitRequest commitReq = commitCaptor.getValue();
    assertEquals(2, commitReq.getWritesCount());
    assertTrue(commitReq.getWrites(0).hasDelete());
    assertEquals(DEST_PREFIX + relativePath, commitReq.getWrites(0).getDelete());

    Document tombstone = commitReq.getWrites(1).getUpdate();
    assertEquals(journalPath, tombstone.getName());
    assertEquals(2500L, tombstone.getFieldsMap().get("hwm").getTimestampValue().getSeconds());
    assertEquals(123000, tombstone.getFieldsMap().get("hwm").getTimestampValue().getNanos());
    verify(metrics).recordOperation(MigrationMetrics.Operation.DELETE);
  }

  @Test
  public void testHwmRejectionOfStaleWriteAndStaleDeleteOnDeeplyNestedDoc() {
    String srcPath = SRC_PREFIX + "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1";
    String journalPath = journalPathFor(srcPath);

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPath, 2000L);
    mockJournals(journals);

    sink.process(buildDoc(srcPath, 1500, "stale-backfill"));
    sink.process(buildDoc(srcPath, 2000, "equal-backfill"));
    sink.process(srcPath, Timestamp.ofTimeSecondsAndNanos(1999, 999999), null);

    verify(client, never()).commit(any(CommitRequest.class));
    verify(client, times(3)).rollback(any(RollbackRequest.class));
    verify(metrics, times(2)).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.NOOP_DELETE);
  }

  @Test
  public void testMixedDepthBatch_createsUpdatesDeletesAndNoopsViaPreFilterAndIsolatedTxns() {
    String l1Create = SRC_PREFIX + "orgs/org1";
    String l3Update = SRC_PREFIX + "orgs/org1/depts/d1/teams/t1";
    String l5StaleWrite = SRC_PREFIX + "orgs/org1/depts/d1/teams/t1/members/m1/tasks/old";
    String l4VirtualDelete = SRC_PREFIX + "ghosts/g1/subA/a1/subB/b1/leaf/del1";
    String l2StaleDelete = SRC_PREFIX + "users/u1/orders/o1";

    Map<String, Long> journals = new HashMap<>();
    journals.put(journalPathFor(l1Create), null);
    journals.put(journalPathFor(l3Update), 1000L);
    journals.put(journalPathFor(l5StaleWrite), 3000L);
    journals.put(journalPathFor(l4VirtualDelete), 1000L);
    journals.put(journalPathFor(l2StaleDelete), 2000L);
    mockJournals(journals);

    List<FirestoreSink.Mutation> batch =
        Arrays.asList(
            writeMutation(buildDoc(l1Create, 500, "l1")),
            writeMutation(buildDoc(l3Update, 1500, "l3-updated")),
            writeMutation(buildDoc(l5StaleWrite, 2500, "l5-stale")),
            new FirestoreSink.Mutation(
                l4VirtualDelete, Timestamp.ofTimeSecondsAndNanos(1800, 0), null),
            new FirestoreSink.Mutation(
                l2StaleDelete, Timestamp.ofTimeSecondsAndNanos(2000, 0), null));

    sink.processBatch(batch);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(3)).commit(commitCaptor.capture());

    Set<String> updatedNames = new HashSet<>();
    Set<String> deletedNames = new HashSet<>();
    for (CommitRequest commitReq : commitCaptor.getAllValues()) {
      assertEquals(2, commitReq.getWritesCount());
      Write opWrite = commitReq.getWrites(0);
      if (opWrite.hasUpdate()) {
        updatedNames.add(opWrite.getUpdate().getName());
      } else if (opWrite.hasDelete()) {
        deletedNames.add(opWrite.getDelete());
      }
    }
    assertEquals(
        new HashSet<>(
            Arrays.asList(
                DEST_PREFIX + "orgs/org1", DEST_PREFIX + "orgs/org1/depts/d1/teams/t1")),
        updatedNames);
    assertEquals(
        new HashSet<>(Arrays.asList(DEST_PREFIX + "ghosts/g1/subA/a1/subB/b1/leaf/del1")),
        deletedNames);

    verify(metrics, times(2)).recordOperation(MigrationMetrics.Operation.WRITE);
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.NOOP_WRITE);
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.DELETE);
    verify(metrics, times(1)).recordOperation(MigrationMetrics.Operation.NOOP_DELETE);
  }
}
