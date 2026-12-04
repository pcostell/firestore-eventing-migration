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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.v1.ArrayValue;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.MapValue;
import com.google.firestore.v1.Value;
import com.google.firestore.v1.Write;
import com.google.protobuf.ByteString;
import com.google.protobuf.NullValue;
import com.google.type.LatLng;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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

/**
 * Exhaustive data-shape unit tests for {@link FirestoreSink} covering all Firestore scalar edge
 * cases, composite/structural shapes, special field/document/collection names, vector embeddings,
 * cross-database {@code reference_value} semantics, and mutation transitions.
 */
@RunWith(MockitoJUnitRunner.class)
public class FirestoreSinkDataShapesTest {

  private static final String SRC_PROJECT = "src-project";
  private static final String SRC_DB = "src-db";
  private static final String DEST_PROJECT = "dest-project";
  private static final String DEST_DB = "dest-db";
  private static final String SRC_DOC_PREFIX =
      "projects/" + SRC_PROJECT + "/databases/" + SRC_DB + "/documents/";
  private static final String DEST_DOC_PREFIX =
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
    configureTransactionMocks(2000L);
  }

  @After
  public void tearDown() {
    sink.close();
  }

  private void configureTransactionMocks(long commitSeconds) {
    lenient().when(client.commit(any(CommitRequest.class))).thenReturn(commitResponse);
    lenient()
        .when(commitResponse.getCommitTime())
        .thenReturn(com.google.protobuf.Timestamp.newBuilder().setSeconds(commitSeconds).build());
    lenient().when(client.batchGetDocumentsCallable()).thenReturn(callable);
  }

  @SuppressWarnings("unchecked")
  private void mockJournalStore(Map<String, com.google.protobuf.Timestamp> journalHwms) {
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
                            ByteString.copyFromUtf8("data-shapes-tx-" + txCounter.incrementAndGet()))
                        .build());
              }
              for (String docPath : req.getDocumentsList()) {
                com.google.protobuf.Timestamp hwm = journalHwms.get(docPath);
                if (hwm != null) {
                  Document journalDoc =
                      Document.newBuilder()
                          .setName(docPath)
                          .putFields("hwm", Value.newBuilder().setTimestampValue(hwm).build())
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

  private void mockNoExistingJournals(int count) {
    mockJournalStore(new HashMap<>());
  }

  private void mockExistingJournal(String sourceFullPath, long hwmSeconds, int hwmNanos) {
    String journalPath =
        DEST_DOC_PREFIX + "_ShadowJournal/" + sink.hashDocName(sourceFullPath);
    Map<String, com.google.protobuf.Timestamp> store = new HashMap<>();
    store.put(
        journalPath,
        com.google.protobuf.Timestamp.newBuilder()
            .setSeconds(hwmSeconds)
            .setNanos(hwmNanos)
            .build());
    mockJournalStore(store);
  }

  private Document processAndCaptureCommittedDoc(Document sourceDoc) {
    mockNoExistingJournals(1);
    sink.process(sourceDoc);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(commitCaptor.capture());

    CommitRequest req = commitCaptor.getValue();
    assertEquals("projects/" + DEST_PROJECT + "/databases/" + DEST_DB, req.getDatabase());
    assertEquals(2, req.getWritesCount());

    Write docWrite = req.getWrites(0);
    assertTrue(docWrite.hasUpdate());
    assertFalse("Full replacement write must not set update_mask", docWrite.hasUpdateMask());

    Write journalWrite = req.getWrites(1);
    assertTrue(journalWrite.hasUpdate());
    assertEquals(
        DEST_DOC_PREFIX + "_ShadowJournal/" + sink.hashDocName(sourceDoc.getName()),
        journalWrite.getUpdate().getName());

    return docWrite.getUpdate();
  }

  private static String srcPath(String relPath) {
    return SRC_DOC_PREFIX + relPath;
  }

  private static String destPath(String relPath) {
    return DEST_DOC_PREFIX + relPath;
  }

  private static Document.Builder docBuilder(String relPath, long updateSeconds, int updateNanos) {
    return Document.newBuilder()
        .setName(srcPath(relPath))
        .setUpdateTime(
            com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(updateSeconds)
                .setNanos(updateNanos)
                .build());
  }

  private static Value nullVal() {
    return Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build();
  }

  private static Value boolVal(boolean b) {
    return Value.newBuilder().setBooleanValue(b).build();
  }

  private static Value intVal(long v) {
    return Value.newBuilder().setIntegerValue(v).build();
  }

  private static Value doubleVal(double d) {
    return Value.newBuilder().setDoubleValue(d).build();
  }

  private static Value strVal(String s) {
    return Value.newBuilder().setStringValue(s).build();
  }

  private static Value bytesVal(byte[] b) {
    return Value.newBuilder().setBytesValue(ByteString.copyFrom(b)).build();
  }

  private static Value tsVal(long seconds, int nanos) {
    return Value.newBuilder()
        .setTimestampValue(
            com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(seconds)
                .setNanos(nanos)
                .build())
        .build();
  }

  private static Value geoVal(double lat, double lng) {
    return Value.newBuilder()
        .setGeoPointValue(LatLng.newBuilder().setLatitude(lat).setLongitude(lng).build())
        .build();
  }

  private static Value refVal(String fullPath) {
    return Value.newBuilder().setReferenceValue(fullPath).build();
  }

  private static Value vectorVal(double... dims) {
    ArrayValue.Builder arr = ArrayValue.newBuilder();
    for (double d : dims) {
      arr.addValues(doubleVal(d));
    }
    return Value.newBuilder()
        .setMapValue(
            MapValue.newBuilder()
                .putFields("__type__", strVal("__vector__"))
                .putFields("value", Value.newBuilder().setArrayValue(arr.build()).build())
                .build())
        .build();
  }

  private static String repeatAscii(String chunk, int targetBytes) {
    StringBuilder sb = new StringBuilder(targetBytes);
    while (sb.length() < targetBytes) {
      sb.append(chunk);
    }
    return sb.substring(0, targetBytes);
  }

  private static byte[] deterministicBinary(int sizeBytes) {
    byte[] data = new byte[sizeBytes];
    for (int i = 0; i < sizeBytes; i++) {
      data[i] = (byte) (i & 0xFF);
    }
    return data;
  }

  @Test
  public void testScalarNullsAndBooleans() {
    Document sourceDoc =
        docBuilder("shapes/nulls_bools", 1000L, 0)
            .putFields("null_top", nullVal())
            .putFields("bool_true", boolVal(true))
            .putFields("bool_false", boolVal(false))
            .putFields(
                "map_with_null",
                Value.newBuilder()
                    .setMapValue(
                        MapValue.newBuilder()
                            .putFields("inner_null", nullVal())
                            .putFields("inner_false", boolVal(false))
                            .build())
                    .build())
            .putFields(
                "array_with_nulls",
                Value.newBuilder()
                    .setArrayValue(
                        ArrayValue.newBuilder()
                            .addValues(nullVal())
                            .addValues(boolVal(true))
                            .addValues(nullVal())
                            .addValues(boolVal(false))
                            .build())
                    .build())
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(destPath("shapes/nulls_bools"), committed.getName());
    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    assertEquals(Value.ValueTypeCase.NULL_VALUE, committed.getFieldsOrThrow("null_top").getValueTypeCase());
    assertTrue(committed.getFieldsOrThrow("bool_true").getBooleanValue());
    assertFalse(committed.getFieldsOrThrow("bool_false").getBooleanValue());
    assertEquals(
        Value.ValueTypeCase.NULL_VALUE,
        committed
            .getFieldsOrThrow("map_with_null")
            .getMapValue()
            .getFieldsOrThrow("inner_null")
            .getValueTypeCase());
    assertEquals(
        Value.ValueTypeCase.NULL_VALUE,
        committed.getFieldsOrThrow("array_with_nulls").getArrayValue().getValues(0).getValueTypeCase());
  }

  @Test
  public void testScalarIntegerEdgeCases() {
    Document sourceDoc =
        docBuilder("shapes/integers", 1000L, 0)
            .putFields("zero", intVal(0L))
            .putFields("neg_one", intVal(-1L))
            .putFields("min_long", intVal(Long.MIN_VALUE))
            .putFields("max_long", intVal(Long.MAX_VALUE))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(0L, committed.getFieldsOrThrow("zero").getIntegerValue());
    assertEquals(-1L, committed.getFieldsOrThrow("neg_one").getIntegerValue());
    assertEquals(Long.MIN_VALUE, committed.getFieldsOrThrow("min_long").getIntegerValue());
    assertEquals(Long.MAX_VALUE, committed.getFieldsOrThrow("max_long").getIntegerValue());
  }

  @Test
  public void testScalarDoubleEdgeCases() {
    Document sourceDoc =
        docBuilder("shapes/doubles", 1000L, 0)
            .putFields("pos_zero", doubleVal(0.0))
            .putFields("neg_zero", doubleVal(-0.0))
            .putFields("nan", doubleVal(Double.NaN))
            .putFields("pos_inf", doubleVal(Double.POSITIVE_INFINITY))
            .putFields("neg_inf", doubleVal(Double.NEGATIVE_INFINITY))
            .putFields("min_val", doubleVal(Double.MIN_VALUE))
            .putFields("max_val", doubleVal(Double.MAX_VALUE))
            .putFields("pi", doubleVal(3.141592653589793))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(
        Double.doubleToRawLongBits(0.0),
        Double.doubleToRawLongBits(committed.getFieldsOrThrow("pos_zero").getDoubleValue()));
    assertEquals(
        Double.doubleToRawLongBits(-0.0),
        Double.doubleToRawLongBits(committed.getFieldsOrThrow("neg_zero").getDoubleValue()));
    assertTrue(Double.isNaN(committed.getFieldsOrThrow("nan").getDoubleValue()));
    assertEquals(
        Double.POSITIVE_INFINITY, committed.getFieldsOrThrow("pos_inf").getDoubleValue(), 0.0);
    assertEquals(
        Double.NEGATIVE_INFINITY, committed.getFieldsOrThrow("neg_inf").getDoubleValue(), 0.0);
    assertEquals(Double.MIN_VALUE, committed.getFieldsOrThrow("min_val").getDoubleValue(), 0.0);
    assertEquals(Double.MAX_VALUE, committed.getFieldsOrThrow("max_val").getDoubleValue(), 0.0);
    assertEquals(
        Double.doubleToRawLongBits(3.141592653589793),
        Double.doubleToRawLongBits(committed.getFieldsOrThrow("pi").getDoubleValue()));
  }

  @Test
  public void testScalarStringEdgeCases() {
    String large100KiB = repeatAscii("0123456789abcdef", 100 * 1024);
    String nfdCombining = "e\u0301";
    String nfcComposed = "\u00e9";

    Document sourceDoc =
        docBuilder("shapes/strings", 1000L, 0)
            .putFields("empty", strVal(""))
            .putFields("whitespace", strVal("   \t\n\r\n  "))
            .putFields("cjk", strVal("日本語テスト中文한국어"))
            .putFields("arabic_rtl", strVal("مرحبا بالعالم"))
            .putFields("combining_nfd", strVal(nfdCombining))
            .putFields("composed_nfc", strVal(nfcComposed))
            .putFields("emoji_surrogates", strVal("🚀🔥👨‍👩‍👧‍👦"))
            .putFields("multiline_escapes", strVal("line1\nline2\r\n\ttab\\backslash\"quote'"))
            .putFields("json_payload", strVal("{\"a\":1,\"b\":[true,null,\"x\"]}"))
            .putFields("xml_payload", strVal("<root attr=\"v\"><item>&amp;lt;</item></root>"))
            .putFields(
                "path_like",
                strVal("projects/foo/databases/(default)/documents/a/b.c/../d"))
            .putFields("large_100kib", strVal(large100KiB))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    assertEquals("", committed.getFieldsOrThrow("empty").getStringValue());
    assertEquals(nfdCombining, committed.getFieldsOrThrow("combining_nfd").getStringValue());
    assertEquals(nfcComposed, committed.getFieldsOrThrow("composed_nfc").getStringValue());
    assertEquals(2, committed.getFieldsOrThrow("combining_nfd").getStringValue().length());
    assertEquals(1, committed.getFieldsOrThrow("composed_nfc").getStringValue().length());
    assertEquals("🚀🔥👨‍👩‍👧‍👦", committed.getFieldsOrThrow("emoji_surrogates").getStringValue());
    assertEquals(100 * 1024, committed.getFieldsOrThrow("large_100kib").getStringValue().length());
  }

  @Test
  public void testScalarTimestampEdgeCases() {
    Document sourceDoc =
        docBuilder("shapes/timestamps", 1000L, 123_456_789)
            .putFields("epoch", tsVal(0L, 0))
            .putFields("pre_epoch_1969", tsVal(-1L, 123_456_000))
            .putFields("pre_epoch_1900", tsVal(-2_208_988_800L, 500_000_000))
            .putFields("micros", tsVal(1_700_000_000L, 123_456_000))
            .putFields("nanos", tsVal(1_700_000_000L, 123_456_789))
            .putFields("far_future_2999", tsVal(32_503_679_999L, 999_999_000))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    assertEquals(0L, committed.getFieldsOrThrow("epoch").getTimestampValue().getSeconds());
    assertEquals(0, committed.getFieldsOrThrow("epoch").getTimestampValue().getNanos());
    assertEquals(-1L, committed.getFieldsOrThrow("pre_epoch_1969").getTimestampValue().getSeconds());
    assertEquals(
        123_456_000, committed.getFieldsOrThrow("pre_epoch_1969").getTimestampValue().getNanos());
    assertEquals(123_456_789, committed.getFieldsOrThrow("nanos").getTimestampValue().getNanos());
    assertEquals(
        32_503_679_999L,
        committed.getFieldsOrThrow("far_future_2999").getTimestampValue().getSeconds());
    assertEquals(
        999_999_000, committed.getFieldsOrThrow("far_future_2999").getTimestampValue().getNanos());
  }

  @Test
  public void testScalarBytesEdgeCases() {
    byte[] rawInvalidUtf8 =
        new byte[] {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xC0, (byte) 0xAF, (byte) 0xFE, (byte) 0xFF, 0x00};
    byte[] large100KiB = deterministicBinary(100 * 1024);

    Document sourceDoc =
        docBuilder("shapes/bytes", 1000L, 0)
            .putFields("empty_bytes", bytesVal(new byte[0]))
            .putFields("raw_invalid_utf8", bytesVal(rawInvalidUtf8))
            .putFields("large_100kib_blob", bytesVal(large100KiB))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(0, committed.getFieldsOrThrow("empty_bytes").getBytesValue().size());
    assertArrayEquals(
        rawInvalidUtf8, committed.getFieldsOrThrow("raw_invalid_utf8").getBytesValue().toByteArray());
    assertArrayEquals(
        large100KiB, committed.getFieldsOrThrow("large_100kib_blob").getBytesValue().toByteArray());
  }

  @Test
  public void testScalarGeoPointEdgeCases() {
    Document sourceDoc =
        docBuilder("shapes/geopoints", 1000L, 0)
            .putFields("origin", geoVal(0.0, 0.0))
            .putFields("max_extreme", geoVal(90.0, 180.0))
            .putFields("min_extreme", geoVal(-90.0, -180.0))
            .putFields("high_precision", geoVal(37.42209361234567, -122.08392209876543))
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    LatLng highPrec = committed.getFieldsOrThrow("high_precision").getGeoPointValue();
    assertEquals(
        Double.doubleToRawLongBits(37.42209361234567),
        Double.doubleToRawLongBits(highPrec.getLatitude()));
    assertEquals(
        Double.doubleToRawLongBits(-122.08392209876543),
        Double.doubleToRawLongBits(highPrec.getLongitude()));
  }

  /**
   * Verifies {@code reference_value} rewriting across databases.
   *
   * <p>{@link FirestoreSink} rewrites both {@link Document#getName()} and any intra-database {@code
   * Value.reference_value} fields (top-level, nested inside maps, inside arrays, and inside
   * maps-in-arrays) whose prefix matches the source database to the destination project/database,
   * while preserving external cross-database references and plain string values verbatim.
   */
  @Test
  public void testDocumentReferences_rewritesIntraDbRefsAndPreservesExternalRefs() {
    String rootRef = srcPath("target_col/target_doc");
    String deepSubcollectionRef =
        srcPath("orgs/org1/teams/team2/members/member3/profiles/prof4");
    String externalRef =
        "projects/external-project/databases/external-db/documents/shared/doc1";
    String sameProjectOtherDbRef =
        "projects/" + SRC_PROJECT + "/databases/other-db/documents/shared/doc2";

    Document sourceDoc =
        docBuilder("shapes/doc_refs", 1000L, 0)
            .putFields("ref_root", refVal(rootRef))
            .putFields("ref_deep_subcollection", refVal(deepSubcollectionRef))
            .putFields("ref_external", refVal(externalRef))
            .putFields("ref_same_project_other_db", refVal(sameProjectOtherDbRef))
            .putFields("str_not_a_ref", strVal(rootRef))
            .putFields(
                "ref_in_map",
                Value.newBuilder()
                    .setMapValue(
                        MapValue.newBuilder()
                            .putFields("nested_ref", refVal(deepSubcollectionRef))
                            .putFields("external_nested_ref", refVal(externalRef))
                            .build())
                    .build())
            .putFields(
                "refs_in_array",
                Value.newBuilder()
                    .setArrayValue(
                        ArrayValue.newBuilder()
                            .addValues(refVal(rootRef))
                            .addValues(refVal(deepSubcollectionRef))
                            .addValues(refVal(externalRef))
                            .build())
                    .build())
            .putFields(
                "ref_in_map_in_array",
                Value.newBuilder()
                    .setArrayValue(
                        ArrayValue.newBuilder()
                            .addValues(
                                Value.newBuilder()
                                    .setMapValue(
                                        MapValue.newBuilder()
                                            .putFields("inner_ref", refVal(rootRef))
                                            .build())
                                    .build())
                            .build())
                    .build())
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    String expectedRootRef = destPath("target_col/target_doc");
    String expectedDeepRef = destPath("orgs/org1/teams/team2/members/member3/profiles/prof4");

    assertEquals(destPath("shapes/doc_refs"), committed.getName());
    assertEquals(expectedRootRef, committed.getFieldsOrThrow("ref_root").getReferenceValue());
    assertEquals(
        expectedDeepRef,
        committed.getFieldsOrThrow("ref_deep_subcollection").getReferenceValue());
    assertEquals(externalRef, committed.getFieldsOrThrow("ref_external").getReferenceValue());
    assertEquals(
        sameProjectOtherDbRef,
        committed.getFieldsOrThrow("ref_same_project_other_db").getReferenceValue());
    // Plain string values that happen to look like source document paths must not be modified.
    assertEquals(rootRef, committed.getFieldsOrThrow("str_not_a_ref").getStringValue());

    MapValue committedMap = committed.getFieldsOrThrow("ref_in_map").getMapValue();
    assertEquals(expectedDeepRef, committedMap.getFieldsOrThrow("nested_ref").getReferenceValue());
    assertEquals(
        externalRef, committedMap.getFieldsOrThrow("external_nested_ref").getReferenceValue());

    ArrayValue committedArray = committed.getFieldsOrThrow("refs_in_array").getArrayValue();
    assertEquals(expectedRootRef, committedArray.getValues(0).getReferenceValue());
    assertEquals(expectedDeepRef, committedArray.getValues(1).getReferenceValue());
    assertEquals(externalRef, committedArray.getValues(2).getReferenceValue());

    assertEquals(
        expectedRootRef,
        committed
            .getFieldsOrThrow("ref_in_map_in_array")
            .getArrayValue()
            .getValues(0)
            .getMapValue()
            .getFieldsOrThrow("inner_ref")
            .getReferenceValue());
  }

  @Test
  public void testVectorValues_protoV1MapEncoding() {
    double[] embedding128 = new double[128];
    for (int i = 0; i < embedding128.length; i++) {
      embedding128[i] = (i - 64) * 0.015625;
    }

    Document sourceDoc =
        docBuilder("shapes/vectors", 1000L, 0)
            .putFields("small_vector", vectorVal(0.1, -0.25, 0.5, 0.0, 1.0))
            .putFields("embedding_128", vectorVal(embedding128))
            .putFields(
                "nested_vector_container",
                Value.newBuilder()
                    .setMapValue(
                        MapValue.newBuilder()
                            .putFields("vec", vectorVal(-1.5, 2.25, 3.75))
                            .build())
                    .build())
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());

    MapValue committedSmallVec = committed.getFieldsOrThrow("small_vector").getMapValue();
    assertEquals("__vector__", committedSmallVec.getFieldsOrThrow("__type__").getStringValue());
    ArrayValue smallArr = committedSmallVec.getFieldsOrThrow("value").getArrayValue();
    assertEquals(5, smallArr.getValuesCount());
    assertEquals(-0.25, smallArr.getValues(1).getDoubleValue(), 0.0);

    ArrayValue emb128Arr =
        committed
            .getFieldsOrThrow("embedding_128")
            .getMapValue()
            .getFieldsOrThrow("value")
            .getArrayValue();
    assertEquals(128, emb128Arr.getValuesCount());
    assertEquals(embedding128[0], emb128Arr.getValues(0).getDoubleValue(), 0.0);
    assertEquals(embedding128[127], emb128Arr.getValues(127).getDoubleValue(), 0.0);
  }

  @Test
  public void testEmptyDocument_zeroFields() {
    Document emptyDoc = docBuilder("shapes/empty_doc", 1000L, 0).build();
    assertEquals(0, emptyDoc.getFieldsCount());

    Document committed = processAndCaptureCommittedDoc(emptyDoc);

    assertEquals(destPath("shapes/empty_doc"), committed.getName());
    assertEquals(0, committed.getFieldsCount());
  }

  @Test
  public void testEmptyMapAndEmptyArray() {
    Value emptyMap = Value.newBuilder().setMapValue(MapValue.getDefaultInstance()).build();
    Value emptyArray = Value.newBuilder().setArrayValue(ArrayValue.getDefaultInstance()).build();

    Document sourceDoc =
        docBuilder("shapes/empty_containers", 1000L, 0)
            .putFields("empty_map", emptyMap)
            .putFields("empty_array", emptyArray)
            .putFields(
                "map_with_empty_array",
                Value.newBuilder()
                    .setMapValue(MapValue.newBuilder().putFields("arr", emptyArray).build())
                    .build())
            .putFields(
                "array_with_empty_map",
                Value.newBuilder()
                    .setArrayValue(ArrayValue.newBuilder().addValues(emptyMap).build())
                    .build())
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertTrue(committed.getFieldsOrThrow("empty_map").hasMapValue());
    assertEquals(0, committed.getFieldsOrThrow("empty_map").getMapValue().getFieldsCount());
    assertTrue(committed.getFieldsOrThrow("empty_array").hasArrayValue());
    assertEquals(0, committed.getFieldsOrThrow("empty_array").getArrayValue().getValuesCount());
    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
  }

  @Test
  public void testDeeplyNestedMaps_tenLevelsDeep() {
    Value current =
        Value.newBuilder()
            .setMapValue(
                MapValue.newBuilder()
                    .putFields("leaf_str", strVal("depth-10-leaf"))
                    .putFields("leaf_int", intVal(10L))
                    .putFields("leaf_null", nullVal())
                    .putFields("leaf_bytes", bytesVal(new byte[] {0x00, (byte) 0xFF}))
                    .build())
            .build();

    for (int depth = 10; depth >= 1; depth--) {
      current =
          Value.newBuilder()
              .setMapValue(
                  MapValue.newBuilder()
                      .putFields("level_" + depth, current)
                      .putFields("depth_marker", intVal(depth))
                      .build())
              .build();
    }

    Document sourceDoc =
        docBuilder("shapes/deep_maps", 1000L, 0).putFields("root", current).build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);
    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());

    // Traverse all 10 levels to verify leaf integrity explicitly.
    Value cursor = committed.getFieldsOrThrow("root");
    for (int depth = 1; depth <= 10; depth++) {
      assertEquals(depth, cursor.getMapValue().getFieldsOrThrow("depth_marker").getIntegerValue());
      cursor = cursor.getMapValue().getFieldsOrThrow("level_" + depth);
    }
    assertEquals("depth-10-leaf", cursor.getMapValue().getFieldsOrThrow("leaf_str").getStringValue());
  }

  @Test
  public void testHeterogeneousArrayAndArraysOfMapsContainingArrays() {
    Value heterogeneous =
        Value.newBuilder()
            .setArrayValue(
                ArrayValue.newBuilder()
                    .addValues(nullVal())
                    .addValues(boolVal(true))
                    .addValues(boolVal(false))
                    .addValues(intVal(Long.MIN_VALUE))
                    .addValues(doubleVal(Double.NaN))
                    .addValues(doubleVal(3.141592653589793))
                    .addValues(strVal("🚀 mixed"))
                    .addValues(tsVal(-1L, 123_456_000))
                    .addValues(bytesVal(new byte[] {0x00, (byte) 0xFF}))
                    .addValues(geoVal(-90.0, 180.0))
                    .addValues(refVal(srcPath("ref_col/ref_doc")))
                    .addValues(
                        Value.newBuilder()
                            .setMapValue(MapValue.newBuilder().putFields("k", strVal("v")).build())
                            .build())
                    .build())
            .build();

    Value innerMapWithArrays =
        Value.newBuilder()
            .setMapValue(
                MapValue.newBuilder()
                    .putFields(
                        "tags",
                        Value.newBuilder()
                            .setArrayValue(
                                ArrayValue.newBuilder()
                                    .addValues(strVal("alpha"))
                                    .addValues(strVal("beta"))
                                    .build())
                            .build())
                    .putFields(
                        "nested_list",
                        Value.newBuilder()
                            .setArrayValue(
                                ArrayValue.newBuilder()
                                    .addValues(
                                        Value.newBuilder()
                                            .setMapValue(
                                                MapValue.newBuilder()
                                                    .putFields(
                                                        "scores",
                                                        Value.newBuilder()
                                                            .setArrayValue(
                                                                ArrayValue.newBuilder()
                                                                    .addValues(intVal(1L))
                                                                    .addValues(doubleVal(2.5))
                                                                    .addValues(nullVal())
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .build())
                    .build())
            .build();

    Value arrayOfMaps =
        Value.newBuilder()
            .setArrayValue(
                ArrayValue.newBuilder()
                    .addValues(innerMapWithArrays)
                    .addValues(Value.newBuilder().setMapValue(MapValue.getDefaultInstance()).build())
                    .build())
            .build();

    Document sourceDoc =
        docBuilder("shapes/arrays", 1000L, 0)
            .putFields("heterogeneous", heterogeneous)
            .putFields("array_of_maps", arrayOfMaps)
            .build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);
    assertEquals(arrayOfMaps, committed.getFieldsOrThrow("array_of_maps"));
    ArrayValue expectedHeterogeneous =
        heterogeneous
            .getArrayValue()
            .toBuilder()
            .setValues(10, refVal(destPath("ref_col/ref_doc")))
            .build();
    assertEquals(
        expectedHeterogeneous, committed.getFieldsOrThrow("heterogeneous").getArrayValue());
    assertEquals(12, committed.getFieldsOrThrow("heterogeneous").getArrayValue().getValuesCount());
    assertTrue(
        Double.isNaN(
            committed.getFieldsOrThrow("heterogeneous").getArrayValue().getValues(4).getDoubleValue()));
  }

  @Test
  public void testWideDocument_120Fields() {
    Document.Builder builder = docBuilder("shapes/wide_doc", 1000L, 0);
    for (int i = 0; i < 120; i++) {
      String key = String.format("field_%03d", i);
      switch (i % 6) {
        case 0:
          builder.putFields(key, strVal("value-" + i));
          break;
        case 1:
          builder.putFields(key, intVal(i * 1000L));
          break;
        case 2:
          builder.putFields(key, doubleVal(i * 0.125));
          break;
        case 3:
          builder.putFields(key, boolVal(i % 2 == 0));
          break;
        case 4:
          builder.putFields(key, nullVal());
          break;
        default:
          builder.putFields(key, bytesVal(new byte[] {(byte) i, 0x00, (byte) 0xFF}));
          break;
      }
    }
    Document sourceDoc = builder.build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(120, committed.getFieldsCount());
    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
  }

  @Test
  public void testLargeDocument_approx500KiB() {
    String str100KiB = repeatAscii("large-firestore-string-payload-", 100 * 1024);
    byte[] blob100KiB = deterministicBinary(100 * 1024);

    Document sourceDoc =
        docBuilder("shapes/large_500kib", 1000L, 0)
            .putFields("str_part_1", strVal(str100KiB))
            .putFields("str_part_2", strVal(str100KiB))
            .putFields("str_part_3", strVal(str100KiB))
            .putFields("blob_part_1", bytesVal(blob100KiB))
            .putFields("blob_part_2", bytesVal(blob100KiB))
            .build();

    int serializedBytes = sourceDoc.getSerializedSize();
    assertTrue("Expected >= 500 KiB payload, got " + serializedBytes, serializedBytes >= 500 * 1024);
    assertTrue("Expected < 1 MiB payload, got " + serializedBytes, serializedBytes < 1024 * 1024);

    Document committed = processAndCaptureCommittedDoc(sourceDoc);
    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    assertEquals(serializedBytes, committed.toBuilder().setName(sourceDoc.getName()).build().getSerializedSize());
  }

  @Test
  public void testSpecialFieldNames() {
    Map<String, String> specialFields = new LinkedHashMap<>();
    specialFields.put("a.b.c", "dots");
    specialFields.put("field with spaces", "spaces");
    specialFields.put("日本語キー", "cjk-key");
    specialFields.put("🔑", "emoji-key");
    specialFields.put("$dollar", "dollar");
    specialFields.put("back`tick", "backtick");
    specialFields.put("slash/key", "slash");
    specialFields.put("~tilde", "tilde");
    specialFields.put("*star", "star");
    specialFields.put("[bracket]", "bracket");

    Document.Builder builder = docBuilder("shapes/special_fields", 1000L, 0);
    MapValue.Builder nestedMap = MapValue.newBuilder();
    for (Map.Entry<String, String> entry : specialFields.entrySet()) {
      builder.putFields(entry.getKey(), strVal(entry.getValue()));
      nestedMap.putFields(entry.getKey(), strVal("nested-" + entry.getValue()));
    }
    builder.putFields("nested_special_map", Value.newBuilder().setMapValue(nestedMap.build()).build());
    Document sourceDoc = builder.build();

    Document committed = processAndCaptureCommittedDoc(sourceDoc);

    assertEquals(sourceDoc.getFieldsMap(), committed.getFieldsMap());
    for (Map.Entry<String, String> entry : specialFields.entrySet()) {
      assertEquals(entry.getValue(), committed.getFieldsOrThrow(entry.getKey()).getStringValue());
      assertEquals(
          "nested-" + entry.getValue(),
          committed
              .getFieldsOrThrow("nested_special_map")
              .getMapValue()
              .getFieldsOrThrow(entry.getKey())
              .getStringValue());
    }
  }

  @Test
  public void testSpecialDocumentIdsAndCollectionIds_inBatch() {
    String longId = "long-doc-id-" + repeatAscii("abcdefghij", 140);
    assertTrue(longId.getBytes(StandardCharsets.UTF_8).length >= 150);

    List<String> relPaths =
        Arrays.asList(
            "special_ids/doc with spaces",
            "special_ids/doc-日本語-العربية-🚀",
            "special_ids/url%20chars#hash?q=1+2&a=b",
            "special_ids/doc-v1.2.3..beta-01",
            "special_ids/12345",
            "special_ids/" + longId,
            "special_ids/prefix_ShadowJournal_suffix",
            "special_ids/my_ShadowJournal",
            "special_ids/_ShadowJournal_copy",
            "special col 日本語 +?#%20/doc-in-special-col",
            "my_ShadowJournal_col/doc1",
            "documents/doc_in_documents_collection",
            "orgs/org 1/teams/team#2/items/item_ShadowJournal_v1");

    mockNoExistingJournals(relPaths.size());

    List<FirestoreSink.Mutation> mutations = new ArrayList<>();
    for (int i = 0; i < relPaths.size(); i++) {
      String rel = relPaths.get(i);
      Document doc =
          docBuilder(rel, 1000L + i, 0).putFields("rel_path", strVal(rel)).build();
      mutations.add(
          new FirestoreSink.Mutation(
              doc.getName(), Timestamp.ofTimeSecondsAndNanos(1000L + i, 0), doc));
    }

    sink.processBatch(mutations);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client, times(relPaths.size())).commit(commitCaptor.capture());

    Map<String, CommitRequest> commitsByDestName = new HashMap<>();
    for (CommitRequest req : commitCaptor.getAllValues()) {
      assertEquals(2, req.getWritesCount());
      commitsByDestName.put(req.getWrites(0).getUpdate().getName(), req);
    }

    Set<String> seenJournalPaths = new HashSet<>();
    for (String rel : relPaths) {
      CommitRequest req = commitsByDestName.get(destPath(rel));
      assertTrue("Missing commit for " + rel, req != null);
      Document committedDoc = req.getWrites(0).getUpdate();
      Document committedJournal = req.getWrites(1).getUpdate();

      assertEquals(destPath(rel), committedDoc.getName());
      assertEquals(rel, committedDoc.getFieldsOrThrow("rel_path").getStringValue());

      String journalName = committedJournal.getName();
      assertTrue(journalName.startsWith(DEST_DOC_PREFIX + "_ShadowJournal/"));
      String journalDocId = journalName.substring((DEST_DOC_PREFIX + "_ShadowJournal/").length());
      assertFalse("Journal hash ID must not contain slashes", journalDocId.contains("/"));
      assertFalse("Journal hash ID must be non-empty", journalDocId.isEmpty());
      assertTrue("Each document must map to a unique journal ID", seenJournalPaths.add(journalName));
    }
  }

  @Test
  public void testMutationShapes_typeReplacementFieldRemovalAndEmptyTransition() {
    String rel = "shapes/mutating_doc";
    String fullSrcPath = srcPath(rel);

    // V1: initial document with fields that will change type or be removed
    Document v1 =
        docBuilder(rel, 1000L, 0)
            .putFields("str_to_map", strVal("initial-string"))
            .putFields("int_to_array", intVal(42L))
            .putFields("non_null_to_null", strVal("not-null"))
            .putFields("removed_field", strVal("will-be-removed"))
            .build();
    Document committedV1 = processAndCaptureCommittedDoc(v1);
    assertEquals(4, committedV1.getFieldsCount());

    // V2: update replaces field types and omits removed_field (full replacement without update_mask)
    reset(client, metrics);
    configureTransactionMocks(3000L);
    mockExistingJournal(fullSrcPath, 1000L, 0);

    Document v2 =
        docBuilder(rel, 2000L, 500)
            .putFields(
                "str_to_map",
                Value.newBuilder()
                    .setMapValue(MapValue.newBuilder().putFields("replaced", boolVal(true)).build())
                    .build())
            .putFields(
                "int_to_array",
                Value.newBuilder()
                    .setArrayValue(
                        ArrayValue.newBuilder()
                            .addValues(strVal("now"))
                            .addValues(strVal("array"))
                            .build())
                    .build())
            .putFields("non_null_to_null", nullVal())
            .build();

    sink.process(v2);

    ArgumentCaptor<CommitRequest> v2Captor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(v2Captor.capture());
    Write v2Write = v2Captor.getValue().getWrites(0);
    assertFalse("Update must replace entire document so removed fields disappear", v2Write.hasUpdateMask());
    Document committedV2 = v2Write.getUpdate();
    assertEquals(3, committedV2.getFieldsCount());
    assertFalse(committedV2.containsFields("removed_field"));
    assertEquals(
        Value.ValueTypeCase.MAP_VALUE, committedV2.getFieldsOrThrow("str_to_map").getValueTypeCase());
    assertEquals(
        Value.ValueTypeCase.ARRAY_VALUE,
        committedV2.getFieldsOrThrow("int_to_array").getValueTypeCase());
    assertEquals(
        Value.ValueTypeCase.NULL_VALUE,
        committedV2.getFieldsOrThrow("non_null_to_null").getValueTypeCase());

    // V3: transition from populated doc to empty {} doc
    reset(client, metrics);
    configureTransactionMocks(4000L);
    mockExistingJournal(fullSrcPath, 2000L, 500);

    Document v3Empty = docBuilder(rel, 3000L, 0).build();
    sink.process(v3Empty);

    ArgumentCaptor<CommitRequest> v3Captor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(client).commit(v3Captor.capture());
    Write v3Write = v3Captor.getValue().getWrites(0);
    assertFalse(v3Write.hasUpdateMask());
    assertEquals(destPath(rel), v3Write.getUpdate().getName());
    assertEquals(0, v3Write.getUpdate().getFieldsCount());
  }
}
