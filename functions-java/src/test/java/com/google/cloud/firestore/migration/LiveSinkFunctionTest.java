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
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.events.cloud.firestore.v1.DocumentEventData;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.GetDocumentRequest;
import com.google.firestore.v1.Value;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class LiveSinkFunctionTest {

  @Mock private FirestoreSink sink;
  @Mock private FirestoreClient sourceClient;
  @Mock private CloudEvent cloudEvent;
  @Mock private CloudEventData cloudEventData;
  @Mock private MigrationMetrics metrics;

  private LiveSinkFunction function;

  @Before
  public void setUp() {
    function = new LiveSinkFunction(sink, sourceClient, metrics, Instant.MIN.toString());
  }

  @Test
  public void testAcceptValidEvent() throws Exception {
    com.google.events.cloud.firestore.v1.Document eventsDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName("projects/test-project/databases/(default)/documents/test_data/doc1")
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();

    OffsetDateTime eventTime = OffsetDateTime.ofInstant(Instant.ofEpochSecond(1000), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(eventData.toByteArray());

    function.accept(cloudEvent);

    verify(sink)
        .process(
            eq("projects/test-project/databases/(default)/documents/test_data/doc1"),
            eq(Timestamp.ofTimeSecondsAndNanos(1000, 0)),
            any(Document.class));
  }

  @Test
  public void testAcceptDeleteEvent() throws Exception {
    com.google.events.cloud.firestore.v1.Document oldDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName("projects/test-project/databases/(default)/documents/test_data/doc1")
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setOldValue(oldDoc).build();

    OffsetDateTime eventTime =
        OffsetDateTime.ofInstant(Instant.ofEpochSecond(2000, 500), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.deleted");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(eventData.toByteArray());

    function.accept(cloudEvent);

    Timestamp expectedDeleteTime = Timestamp.ofTimeSecondsAndNanos(2000, 500);
    verify(sink)
        .process(
            eq("projects/test-project/databases/(default)/documents/test_data/doc1"),
            eq(expectedDeleteTime),
            org.mockito.ArgumentMatchers.isNull());
  }

  @Test
  public void testAcceptHoldSyncStart_discardsAsNoopTimeDelay() throws Exception {
    LiveSinkFunction customFunction = new LiveSinkFunction(sink, metrics, "HOLD");
    OffsetDateTime eventTime = OffsetDateTime.ofInstant(Instant.ofEpochSecond(1000), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");

    customFunction.accept(cloudEvent);

    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_TIMEDELAY);
    verifyNoInteractions(sink);
  }

  @Test
  public void testAcceptUnsetSyncStart_failsClosed() throws Exception {
    LiveSinkFunction customFunction = new LiveSinkFunction(sink, metrics, null);
    OffsetDateTime eventTime = OffsetDateTime.ofInstant(Instant.ofEpochSecond(1000), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");

    try {
      customFunction.accept(cloudEvent);
      fail("Expected IllegalStateException when SYNC_START is unset");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getMessage().contains("SYNC_START"));
    }
    verifyNoInteractions(sink);
    verifyNoInteractions(metrics);
  }

  @Test
  public void testAcceptBeforeSyncStart() throws Exception {
    LiveSinkFunction customFunction =
        new LiveSinkFunction(sink, metrics, "2026-05-29T20:45:00Z");
    OffsetDateTime eventTime = OffsetDateTime.parse("2026-05-29T20:40:00Z");
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");

    customFunction.accept(cloudEvent);

    verify(metrics).recordOperation(MigrationMetrics.Operation.NOOP_TIMEDELAY);
    verifyNoInteractions(sink);
  }

  @Test
  public void testAcceptFieldsDropped_hydratesSnapshotFromSourceAtCommitTime() throws Exception {
    String docName = "projects/src-proj/databases/src-db/documents/large_col/huge_doc";
    com.google.events.cloud.firestore.v1.Document droppedEventDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(docName)
            .putFields(
                "__fields_dropped__",
                com.google.events.cloud.firestore.v1.Value.newBuilder().setBooleanValue(true).build())
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(droppedEventDoc).build();

    OffsetDateTime eventTime =
        OffsetDateTime.ofInstant(Instant.ofEpochSecond(5000L, 123_456_000), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(eventData.toByteArray());

    Document hydratedDoc =
        Document.newBuilder()
            .setName(docName)
            .putFields("payload", Value.newBuilder().setStringValue("full-hydrated-body").build())
            .build();
    when(sourceClient.getDocument(any(GetDocumentRequest.class))).thenReturn(hydratedDoc);

    function.accept(cloudEvent);

    ArgumentCaptor<GetDocumentRequest> getCaptor =
        ArgumentCaptor.forClass(GetDocumentRequest.class);
    verify(sourceClient).getDocument(getCaptor.capture());

    GetDocumentRequest req = getCaptor.getValue();
    assertEquals(docName, req.getName());
    assertTrue("Must perform snapshot read at exact commit_time", req.hasReadTime());
    assertEquals(5000L, req.getReadTime().getSeconds());
    assertEquals(123_456_000, req.getReadTime().getNanos());

    verify(sink)
        .process(
            eq(docName),
            eq(Timestamp.ofTimeSecondsAndNanos(5000L, 123_456_000)),
            eq(hydratedDoc));
  }

  @Test
  public void testAcceptRootShadowJournalEvent_isSkippedWhileSubcollectionShadowJournalIsProcessed()
      throws Exception {
    com.google.events.cloud.firestore.v1.Document rootJournal =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName("projects/test-project/databases/(default)/documents/_ShadowJournal/abc123")
            .build();
    DocumentEventData rootEvent = DocumentEventData.newBuilder().setValue(rootJournal).build();

    OffsetDateTime eventTime = OffsetDateTime.ofInstant(Instant.ofEpochSecond(1000), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(rootEvent.toByteArray());

    function.accept(cloudEvent);
    verifyNoInteractions(sink);

    com.google.events.cloud.firestore.v1.Document nestedJournal =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName("projects/test-project/databases/(default)/documents/users/u1/_ShadowJournal/doc1")
            .build();
    DocumentEventData nestedEvent = DocumentEventData.newBuilder().setValue(nestedJournal).build();
    when(cloudEventData.toBytes()).thenReturn(nestedEvent.toByteArray());

    function.accept(cloudEvent);
    verify(sink)
        .process(
            eq("projects/test-project/databases/(default)/documents/users/u1/_ShadowJournal/doc1"),
            eq(Timestamp.ofTimeSecondsAndNanos(1000, 0)),
            any(Document.class));
  }
}
