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
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.events.cloud.firestore.v1.DocumentEventData;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.BeginTransactionRequest;
import com.google.firestore.v1.BeginTransactionResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.protobuf.ByteString;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class LiveSinkFunctionNestedSubcollectionsTest {

  private static final String SRC_PREFIX = "projects/src-project/databases/src-db/documents/";

  @Mock private FirestoreSink sink;
  @Mock private MigrationMetrics metrics;

  private LiveSinkFunction function;

  @Before
  public void setUp() {
    function = new LiveSinkFunction(sink);
  }

  private CloudEvent buildCloudEvent(
      String eventType, Instant commitInstant, DocumentEventData eventData) {
    CloudEvent event = mock(CloudEvent.class);
    CloudEventData data = mock(CloudEventData.class);
    when(event.getType()).thenReturn(eventType);
    when(event.getTime()).thenReturn(OffsetDateTime.ofInstant(commitInstant, ZoneOffset.UTC));
    lenient().when(event.getData()).thenReturn(data);
    lenient().when(data.toBytes()).thenReturn(eventData.toByteArray());
    return event;
  }

  private com.google.events.cloud.firestore.v1.Document buildEventDoc(
      String fullPath, String fieldVal) {
    return com.google.events.cloud.firestore.v1.Document.newBuilder()
        .setName(fullPath)
        .putFields(
            "stage",
            com.google.events.cloud.firestore.v1.Value.newBuilder()
                .setStringValue(fieldVal)
                .build())
        .build();
  }

  @Test
  public void testCreateDeeplyNestedDocument_5LevelsDeep_passesExactPathAndFields()
      throws Exception {
    String deepPath = SRC_PREFIX + "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1";
    DocumentEventData eventData =
        DocumentEventData.newBuilder()
            .setValue(buildEventDoc(deepPath, "level5-create"))
            .build();

    Instant commitInstant = Instant.ofEpochSecond(1700000100L, 456000);
    CloudEvent event =
        buildCloudEvent("google.cloud.firestore.document.v1.written", commitInstant, eventData);

    function.accept(event);

    ArgumentCaptor<com.google.firestore.v1.Document> docCaptor =
        ArgumentCaptor.forClass(com.google.firestore.v1.Document.class);
    verify(sink)
        .process(
            eq(deepPath),
            eq(Timestamp.ofTimeSecondsAndNanos(1700000100L, 456000)),
            docCaptor.capture());

    com.google.firestore.v1.Document forwarded = docCaptor.getValue();
    assertEquals(deepPath, forwarded.getName());
    assertEquals("level5-create", forwarded.getFieldsMap().get("stage").getStringValue());
  }

  @Test
  public void testUpdateDeeplyNestedDocument_forwardsNewValueAndExactCommitTime()
      throws Exception {
    String nestedPath = SRC_PREFIX + "users/u1/orders/o1/items/i1/notes/n1";
    DocumentEventData eventData =
        DocumentEventData.newBuilder()
            .setOldValue(buildEventDoc(nestedPath, "before-update"))
            .setValue(buildEventDoc(nestedPath, "after-update"))
            .build();

    Instant commitInstant = Instant.ofEpochSecond(1700000200L, 789000);
    CloudEvent event =
        buildCloudEvent("google.cloud.firestore.document.v1.written", commitInstant, eventData);

    function.accept(event);

    ArgumentCaptor<com.google.firestore.v1.Document> docCaptor =
        ArgumentCaptor.forClass(com.google.firestore.v1.Document.class);
    verify(sink)
        .process(
            eq(nestedPath),
            eq(Timestamp.ofTimeSecondsAndNanos(1700000200L, 789000)),
            docCaptor.capture());

    assertEquals("after-update", docCaptor.getValue().getFieldsMap().get("stage").getStringValue());
  }

  @Test
  public void testDeleteDeeplyNestedDocument_passesNullDocumentAndExactPath() throws Exception {
    String deepPath = SRC_PREFIX + "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1";
    DocumentEventData eventData =
        DocumentEventData.newBuilder()
            .setOldValue(buildEventDoc(deepPath, "to-delete"))
            .build();

    Instant commitInstant = Instant.ofEpochSecond(1700000300L, 111000);
    CloudEvent event =
        buildCloudEvent("google.cloud.firestore.document.v1.written", commitInstant, eventData);

    function.accept(event);

    verify(sink)
        .process(
            eq(deepPath),
            eq(Timestamp.ofTimeSecondsAndNanos(1700000300L, 111000)),
            isNull());
  }

  @Test
  public void testVirtualParentNestedDocument_createAndDelete_forwardedAccurately()
      throws Exception {
    String virtualPath = SRC_PREFIX + "ghosts/nonexistent/subA/nonexistent2/subB/leaf1";

    CloudEvent createEvent =
        buildCloudEvent(
            "google.cloud.firestore.document.v1.written",
            Instant.ofEpochSecond(1700000400L, 0),
            DocumentEventData.newBuilder()
                .setValue(buildEventDoc(virtualPath, "virtual-create"))
                .build());
    function.accept(createEvent);

    CloudEvent deleteEvent =
        buildCloudEvent(
            "google.cloud.firestore.document.v1.written",
            Instant.ofEpochSecond(1700000500L, 0),
            DocumentEventData.newBuilder()
                .setOldValue(buildEventDoc(virtualPath, "virtual-create"))
                .build());
    function.accept(deleteEvent);

    verify(sink)
        .process(
            eq(virtualPath),
            eq(Timestamp.ofTimeSecondsAndNanos(1700000400L, 0)),
            any(com.google.firestore.v1.Document.class));
    verify(sink)
        .process(eq(virtualPath), eq(Timestamp.ofTimeSecondsAndNanos(1700000500L, 0)), isNull());
  }

  @Test
  public void testSameCollectionIdAtMultipleDepths_dispatchesAllDistinctPaths() throws Exception {
    String depth1 = SRC_PREFIX + "items/id1";
    String depth2 = SRC_PREFIX + "users/u1/items/id1";
    String depth3 = SRC_PREFIX + "users/u1/orders/o1/items/id1";

    String[] paths = {depth1, depth2, depth3};
    for (int i = 0; i < paths.length; i++) {
      CloudEvent event =
          buildCloudEvent(
              "google.cloud.firestore.document.v1.written",
              Instant.ofEpochSecond(1700001000L + i, 0),
              DocumentEventData.newBuilder()
                  .setValue(buildEventDoc(paths[i], "depth-" + (i + 1)))
                  .build());
      function.accept(event);
    }

    for (int i = 0; i < paths.length; i++) {
      verify(sink)
          .process(
              eq(paths[i]),
              eq(Timestamp.ofTimeSecondsAndNanos(1700001000L + i, 0)),
              any(com.google.firestore.v1.Document.class));
    }
  }

  @Test
  public void testNestedDocumentBeforeSyncStart_isDiscarded() throws Exception {
    LiveSinkFunction gatedFn = new LiveSinkFunction(sink, metrics, "2026-06-01T12:00:00Z");
    String nestedPath = SRC_PREFIX + "orgs/org1/depts/dept1/teams/team1/tasks/t1";
    CloudEvent event =
        buildCloudEvent(
            "google.cloud.firestore.document.v1.written",
            Instant.parse("2026-06-01T11:59:59Z"),
            DocumentEventData.newBuilder().setValue(buildEventDoc(nestedPath, "early")).build());

    gatedFn.accept(event);

    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_TIMEDELAY);
    verifyNoInteractions(sink);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testEndToEndWithRealFirestoreSink_nestedCreateAndDeleteRewritePaths()
      throws Exception {
    FirestoreClient client = mock(FirestoreClient.class);
    when(client.commit(any(CommitRequest.class)))
        .thenReturn(
            CommitResponse.newBuilder()
                .setCommitTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(9999).build())
                .build());

    ServerStreamingCallable<BatchGetDocumentsRequest, BatchGetDocumentsResponse> batchGetCallable =
        mock(ServerStreamingCallable.class);
    ServerStream<BatchGetDocumentsResponse> stream = mock(ServerStream.class);
    BatchGetDocumentsResponse txResp =
        BatchGetDocumentsResponse.newBuilder()
            .setTransaction(ByteString.copyFromUtf8("live-tx"))
            .build();
    BatchGetDocumentsResponse notFound = BatchGetDocumentsResponse.newBuilder().build();
    when(client.batchGetDocumentsCallable()).thenReturn(batchGetCallable);
    when(batchGetCallable.call(any(BatchGetDocumentsRequest.class))).thenReturn(stream);
    when(stream.iterator())
        .thenAnswer(inv -> java.util.Arrays.asList(txResp, notFound).iterator());

    FirestoreSink realSink = new FirestoreSink(client, metrics, "dest-project", "dest-db");
    LiveSinkFunction liveFn = new LiveSinkFunction(realSink, metrics, "2020-01-01T00:00:00Z");

    String relPath = "orgs/org1/depts/dept1/teams/team1/members/m1";
    String srcPath = SRC_PREFIX + relPath;
    String expectedDestPath = "projects/dest-project/databases/dest-db/documents/" + relPath;

    // 1. Live create
    liveFn.accept(
        buildCloudEvent(
            "google.cloud.firestore.document.v1.written",
            Instant.ofEpochSecond(1700002000L, 0),
            DocumentEventData.newBuilder().setValue(buildEventDoc(srcPath, "live-create")).build()));

    // 2. Live delete
    liveFn.accept(
        buildCloudEvent(
            "google.cloud.firestore.document.v1.written",
            Instant.ofEpochSecond(1700002010L, 0),
            DocumentEventData.newBuilder()
                .setOldValue(buildEventDoc(srcPath, "live-create"))
                .build()));

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, org.mockito.Mockito.times(2)).commit(commitCaptor.capture());

    CommitRequest createCommit = commitCaptor.getAllValues().get(0);
    assertEquals(expectedDestPath, createCommit.getWrites(0).getUpdate().getName());
    assertEquals(
        "live-create",
        createCommit.getWrites(0).getUpdate().getFieldsMap().get("stage").getStringValue());

    CommitRequest deleteCommit = commitCaptor.getAllValues().get(1);
    assertTrue(deleteCommit.getWrites(0).hasDelete());
    assertEquals(expectedDestPath, deleteCommit.getWrites(0).getDelete());
  }
}
