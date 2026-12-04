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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.events.cloud.firestore.v1.ArrayValue;
import com.google.events.cloud.firestore.v1.DocumentEventData;
import com.google.events.cloud.firestore.v1.DocumentMask;
import com.google.events.cloud.firestore.v1.MapValue;
import com.google.events.cloud.firestore.v1.Value;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.BeginTransactionRequest;
import com.google.firestore.v1.BeginTransactionResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Write;
import com.google.protobuf.ByteString;
import com.google.protobuf.NullValue;
import com.google.type.LatLng;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

/**
 * Exhaustive data-shape and proto wire-format round-trip tests for {@link LiveSinkFunction}.
 *
 * <p>Verifies lossless byte-level conversion from Eventarc's {@link
 * com.google.events.cloud.firestore.v1.DocumentEventData} / {@link
 * com.google.events.cloud.firestore.v1.Document} to Firestore's {@link
 * com.google.firestore.v1.Document}, plus end-to-end handoff into a real {@link FirestoreSink}.
 */
@RunWith(MockitoJUnitRunner.class)
public class LiveSinkFunctionDataShapesTest {

  private static final String SRC_PROJECT = "src-project";
  private static final String SRC_DB = "src-db";
  private static final String DEST_PROJECT = "dest-project";
  private static final String DEST_DB = "dest-db";
  private static final String SRC_DOC_PREFIX =
      "projects/" + SRC_PROJECT + "/databases/" + SRC_DB + "/documents/";
  private static final String DEST_DOC_PREFIX =
      "projects/" + DEST_PROJECT + "/databases/" + DEST_DB + "/documents/";

  @Mock private FirestoreSink mockSink;
  @Mock private CloudEvent cloudEvent;
  @Mock private CloudEventData cloudEventData;

  private LiveSinkFunction function;

  @Before
  public void setUp() {
    function = new LiveSinkFunction(mockSink);
  }

  private static String srcPath(String relPath) {
    return SRC_DOC_PREFIX + relPath;
  }

  private static String destPath(String relPath) {
    return DEST_DOC_PREFIX + relPath;
  }

  private static Value evNull() {
    return Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build();
  }

  private static Value evBool(boolean b) {
    return Value.newBuilder().setBooleanValue(b).build();
  }

  private static Value evInt(long v) {
    return Value.newBuilder().setIntegerValue(v).build();
  }

  private static Value evDouble(double d) {
    return Value.newBuilder().setDoubleValue(d).build();
  }

  private static Value evStr(String s) {
    return Value.newBuilder().setStringValue(s).build();
  }

  private static Value evBytes(byte[] b) {
    return Value.newBuilder().setBytesValue(ByteString.copyFrom(b)).build();
  }

  private static Value evTs(long seconds, int nanos) {
    return Value.newBuilder()
        .setTimestampValue(
            com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(seconds)
                .setNanos(nanos)
                .build())
        .build();
  }

  private static Value evGeo(double lat, double lng) {
    return Value.newBuilder()
        .setGeoPointValue(LatLng.newBuilder().setLatitude(lat).setLongitude(lng).build())
        .build();
  }

  private static Value evRef(String fullPath) {
    return Value.newBuilder().setReferenceValue(fullPath).build();
  }

  private static Value evVector(double... dims) {
    ArrayValue.Builder arr = ArrayValue.newBuilder();
    for (double d : dims) {
      arr.addValues(evDouble(d));
    }
    return Value.newBuilder()
        .setMapValue(
            MapValue.newBuilder()
                .putFields("__type__", evStr("__vector__"))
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

  private com.google.firestore.v1.Document dispatchWriteAndCapture(
      DocumentEventData eventData, long eventSeconds, int eventNanos) throws Exception {
    OffsetDateTime eventTime =
        OffsetDateTime.ofInstant(Instant.ofEpochSecond(eventSeconds, eventNanos), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(eventData.toByteArray());

    function.accept(cloudEvent);

    ArgumentCaptor<com.google.firestore.v1.Document> docCaptor =
        ArgumentCaptor.forClass(com.google.firestore.v1.Document.class);
    verify(mockSink)
        .process(
            eq(eventData.getValue().getName()),
            eq(Timestamp.ofTimeSecondsAndNanos(eventSeconds, eventNanos)),
            docCaptor.capture());

    com.google.firestore.v1.Document parsed = docCaptor.getValue();
    assertNotNull(parsed);
    assertNoUnknownFields(parsed);
    return parsed;
  }

  private static void assertNoUnknownFields(com.google.firestore.v1.Document doc) {
    assertTrue(
        "Parsed Firestore Document must have no unknown proto fields",
        doc.getUnknownFields().asMap().isEmpty());
    for (com.google.firestore.v1.Value v : doc.getFieldsMap().values()) {
      assertNoUnknownFields(v);
    }
  }

  private static void assertNoUnknownFields(com.google.firestore.v1.Value value) {
    assertTrue(
        "Parsed Firestore Value must have no unknown proto fields: " + value.getValueTypeCase(),
        value.getUnknownFields().asMap().isEmpty());
    if (value.hasMapValue()) {
      assertTrue(value.getMapValue().getUnknownFields().asMap().isEmpty());
      for (com.google.firestore.v1.Value child : value.getMapValue().getFieldsMap().values()) {
        assertNoUnknownFields(child);
      }
    } else if (value.hasArrayValue()) {
      assertTrue(value.getArrayValue().getUnknownFields().asMap().isEmpty());
      for (com.google.firestore.v1.Value elem : value.getArrayValue().getValuesList()) {
        assertNoUnknownFields(elem);
      }
    }
  }

  @Test
  public void testRoundTrip_allScalarEdgeCases() throws Exception {
    String large100KiBStr = repeatAscii("0123456789abcdef", 100 * 1024);
    byte[] rawInvalidUtf8 =
        new byte[] {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xC0, (byte) 0xAF, (byte) 0xFE, (byte) 0xFF, 0x00};
    byte[] large100KiBBytes = deterministicBinary(100 * 1024);
    String rootRef = srcPath("ref_targets/root_doc");
    String nestedRef = srcPath("orgs/org1/teams/team2/members/member3/profiles/prof4");

    com.google.events.cloud.firestore.v1.Document eventsDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/all_scalars"))
            .setCreateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1700000000L).setNanos(111000).build())
            .setUpdateTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(1700000005L).setNanos(222000).build())
            // Null & booleans
            .putFields("null_val", evNull())
            .putFields("bool_true", evBool(true))
            .putFields("bool_false", evBool(false))
            // Integers
            .putFields("int_zero", evInt(0L))
            .putFields("int_neg_one", evInt(-1L))
            .putFields("int_min", evInt(Long.MIN_VALUE))
            .putFields("int_max", evInt(Long.MAX_VALUE))
            // Doubles
            .putFields("dbl_pos_zero", evDouble(0.0))
            .putFields("dbl_neg_zero", evDouble(-0.0))
            .putFields("dbl_nan", evDouble(Double.NaN))
            .putFields("dbl_pos_inf", evDouble(Double.POSITIVE_INFINITY))
            .putFields("dbl_neg_inf", evDouble(Double.NEGATIVE_INFINITY))
            .putFields("dbl_min", evDouble(Double.MIN_VALUE))
            .putFields("dbl_max", evDouble(Double.MAX_VALUE))
            .putFields("dbl_pi", evDouble(3.141592653589793))
            // Strings
            .putFields("str_empty", evStr(""))
            .putFields("str_whitespace", evStr("   \t\n\r\n  "))
            .putFields("str_cjk", evStr("日本語テスト中文한국어"))
            .putFields("str_arabic_rtl", evStr("مرحبا بالعالم"))
            .putFields("str_combining_nfd", evStr("e\u0301"))
            .putFields("str_composed_nfc", evStr("\u00e9"))
            .putFields("str_emoji_zwj", evStr("🚀🔥👨‍👩‍👧‍👦"))
            .putFields("str_multiline", evStr("line1\nline2\r\n\ttab\\slash\"quote"))
            .putFields("str_json", evStr("{\"a\":1,\"b\":[true,null]}"))
            .putFields("str_xml", evStr("<root attr=\"v\">&amp;</root>"))
            .putFields("str_path_like", evStr("projects/p/databases/(default)/documents/a/b.c/../d"))
            .putFields("str_large_100kib", evStr(large100KiBStr))
            // Timestamps
            .putFields("ts_epoch", evTs(0L, 0))
            .putFields("ts_pre_epoch", evTs(-1L, 123_456_000))
            .putFields("ts_micros", evTs(1_700_000_000L, 123_456_000))
            .putFields("ts_nanos", evTs(1_700_000_000L, 123_456_789))
            .putFields("ts_far_future", evTs(32_503_679_999L, 999_999_000))
            // Bytes
            .putFields("bytes_empty", evBytes(new byte[0]))
            .putFields("bytes_invalid_utf8", evBytes(rawInvalidUtf8))
            .putFields("bytes_large_100kib", evBytes(large100KiBBytes))
            // GeoPoints
            .putFields("geo_origin", evGeo(0.0, 0.0))
            .putFields("geo_max", evGeo(90.0, 180.0))
            .putFields("geo_min", evGeo(-90.0, -180.0))
            .putFields("geo_high_prec", evGeo(37.42209361234567, -122.08392209876543))
            // DocumentReferences
            .putFields("ref_root", evRef(rootRef))
            .putFields("ref_deep_subcollection", evRef(nestedRef))
            // Vector embedding (Firestore v1 map encoding)
            .putFields("vector_embedding", evVector(0.1, -0.25, 0.5, 0.0, 1.0))
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();
    com.google.firestore.v1.Document parsed =
        dispatchWriteAndCapture(eventData, 1_700_000_005L, 222_333_444);

    assertEquals(eventsDoc.getName(), parsed.getName());
    assertEquals(eventsDoc.getCreateTime(), parsed.getCreateTime());
    assertEquals(eventsDoc.getUpdateTime(), parsed.getUpdateTime());
    assertEquals(eventsDoc.getFieldsCount(), parsed.getFieldsCount());

    // Null & booleans
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.NULL_VALUE,
        parsed.getFieldsOrThrow("null_val").getValueTypeCase());
    assertTrue(parsed.getFieldsOrThrow("bool_true").getBooleanValue());
    assertFalse(parsed.getFieldsOrThrow("bool_false").getBooleanValue());

    // Integers
    assertEquals(0L, parsed.getFieldsOrThrow("int_zero").getIntegerValue());
    assertEquals(-1L, parsed.getFieldsOrThrow("int_neg_one").getIntegerValue());
    assertEquals(Long.MIN_VALUE, parsed.getFieldsOrThrow("int_min").getIntegerValue());
    assertEquals(Long.MAX_VALUE, parsed.getFieldsOrThrow("int_max").getIntegerValue());

    // Doubles (bit-exact including -0.0 and NaN)
    assertEquals(
        Double.doubleToRawLongBits(0.0),
        Double.doubleToRawLongBits(parsed.getFieldsOrThrow("dbl_pos_zero").getDoubleValue()));
    assertEquals(
        Double.doubleToRawLongBits(-0.0),
        Double.doubleToRawLongBits(parsed.getFieldsOrThrow("dbl_neg_zero").getDoubleValue()));
    assertTrue(Double.isNaN(parsed.getFieldsOrThrow("dbl_nan").getDoubleValue()));
    assertEquals(
        Double.POSITIVE_INFINITY, parsed.getFieldsOrThrow("dbl_pos_inf").getDoubleValue(), 0.0);
    assertEquals(
        Double.NEGATIVE_INFINITY, parsed.getFieldsOrThrow("dbl_neg_inf").getDoubleValue(), 0.0);
    assertEquals(Double.MIN_VALUE, parsed.getFieldsOrThrow("dbl_min").getDoubleValue(), 0.0);
    assertEquals(Double.MAX_VALUE, parsed.getFieldsOrThrow("dbl_max").getDoubleValue(), 0.0);
    assertEquals(
        Double.doubleToRawLongBits(3.141592653589793),
        Double.doubleToRawLongBits(parsed.getFieldsOrThrow("dbl_pi").getDoubleValue()));

    // Strings
    assertEquals("", parsed.getFieldsOrThrow("str_empty").getStringValue());
    assertEquals("   \t\n\r\n  ", parsed.getFieldsOrThrow("str_whitespace").getStringValue());
    assertEquals("日本語テスト中文한국어", parsed.getFieldsOrThrow("str_cjk").getStringValue());
    assertEquals("مرحبا بالعالم", parsed.getFieldsOrThrow("str_arabic_rtl").getStringValue());
    assertEquals("e\u0301", parsed.getFieldsOrThrow("str_combining_nfd").getStringValue());
    assertEquals("\u00e9", parsed.getFieldsOrThrow("str_composed_nfc").getStringValue());
    assertEquals("🚀🔥👨‍👩‍👧‍👦", parsed.getFieldsOrThrow("str_emoji_zwj").getStringValue());
    assertEquals(
        "line1\nline2\r\n\ttab\\slash\"quote",
        parsed.getFieldsOrThrow("str_multiline").getStringValue());
    assertEquals("{\"a\":1,\"b\":[true,null]}", parsed.getFieldsOrThrow("str_json").getStringValue());
    assertEquals("<root attr=\"v\">&amp;</root>", parsed.getFieldsOrThrow("str_xml").getStringValue());
    assertEquals(
        "projects/p/databases/(default)/documents/a/b.c/../d",
        parsed.getFieldsOrThrow("str_path_like").getStringValue());
    assertEquals(large100KiBStr, parsed.getFieldsOrThrow("str_large_100kib").getStringValue());

    // Timestamps
    assertEquals(0L, parsed.getFieldsOrThrow("ts_epoch").getTimestampValue().getSeconds());
    assertEquals(0, parsed.getFieldsOrThrow("ts_epoch").getTimestampValue().getNanos());
    assertEquals(-1L, parsed.getFieldsOrThrow("ts_pre_epoch").getTimestampValue().getSeconds());
    assertEquals(123_456_000, parsed.getFieldsOrThrow("ts_pre_epoch").getTimestampValue().getNanos());
    assertEquals(123_456_000, parsed.getFieldsOrThrow("ts_micros").getTimestampValue().getNanos());
    assertEquals(123_456_789, parsed.getFieldsOrThrow("ts_nanos").getTimestampValue().getNanos());
    assertEquals(
        32_503_679_999L, parsed.getFieldsOrThrow("ts_far_future").getTimestampValue().getSeconds());
    assertEquals(
        999_999_000, parsed.getFieldsOrThrow("ts_far_future").getTimestampValue().getNanos());

    // Bytes
    assertEquals(0, parsed.getFieldsOrThrow("bytes_empty").getBytesValue().size());
    assertArrayEquals(
        rawInvalidUtf8, parsed.getFieldsOrThrow("bytes_invalid_utf8").getBytesValue().toByteArray());
    assertArrayEquals(
        large100KiBBytes, parsed.getFieldsOrThrow("bytes_large_100kib").getBytesValue().toByteArray());

    // GeoPoints
    assertEquals(0.0, parsed.getFieldsOrThrow("geo_origin").getGeoPointValue().getLatitude(), 0.0);
    assertEquals(0.0, parsed.getFieldsOrThrow("geo_origin").getGeoPointValue().getLongitude(), 0.0);
    assertEquals(90.0, parsed.getFieldsOrThrow("geo_max").getGeoPointValue().getLatitude(), 0.0);
    assertEquals(180.0, parsed.getFieldsOrThrow("geo_max").getGeoPointValue().getLongitude(), 0.0);
    assertEquals(-90.0, parsed.getFieldsOrThrow("geo_min").getGeoPointValue().getLatitude(), 0.0);
    assertEquals(-180.0, parsed.getFieldsOrThrow("geo_min").getGeoPointValue().getLongitude(), 0.0);
    assertEquals(
        Double.doubleToRawLongBits(37.42209361234567),
        Double.doubleToRawLongBits(
            parsed.getFieldsOrThrow("geo_high_prec").getGeoPointValue().getLatitude()));
    assertEquals(
        Double.doubleToRawLongBits(-122.08392209876543),
        Double.doubleToRawLongBits(
            parsed.getFieldsOrThrow("geo_high_prec").getGeoPointValue().getLongitude()));

    // DocumentReferences
    assertEquals(rootRef, parsed.getFieldsOrThrow("ref_root").getReferenceValue());
    assertEquals(nestedRef, parsed.getFieldsOrThrow("ref_deep_subcollection").getReferenceValue());

    // Vector embedding
    com.google.firestore.v1.MapValue vecMap =
        parsed.getFieldsOrThrow("vector_embedding").getMapValue();
    assertEquals("__vector__", vecMap.getFieldsOrThrow("__type__").getStringValue());
    com.google.firestore.v1.ArrayValue vecArr = vecMap.getFieldsOrThrow("value").getArrayValue();
    assertEquals(5, vecArr.getValuesCount());
    assertEquals(0.1, vecArr.getValues(0).getDoubleValue(), 0.0);
    assertEquals(-0.25, vecArr.getValues(1).getDoubleValue(), 0.0);
    assertEquals(0.5, vecArr.getValues(2).getDoubleValue(), 0.0);
    assertEquals(0.0, vecArr.getValues(3).getDoubleValue(), 0.0);
    assertEquals(1.0, vecArr.getValues(4).getDoubleValue(), 0.0);
  }

  @Test
  public void testRoundTrip_emptyDocument_zeroFieldsIsWriteNotDelete() throws Exception {
    com.google.events.cloud.firestore.v1.Document emptyDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/empty_doc"))
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(emptyDoc).build();
    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(eventData, 1000L, 0);

    assertEquals(srcPath("live_shapes/empty_doc"), parsed.getName());
    assertEquals(0, parsed.getFieldsCount());
  }

  @Test
  public void testRoundTrip_emptyContainersAndDeeplyNestedMaps() throws Exception {
    Value emptyMap = Value.newBuilder().setMapValue(MapValue.getDefaultInstance()).build();
    Value emptyArray = Value.newBuilder().setArrayValue(ArrayValue.getDefaultInstance()).build();

    Value deep =
        Value.newBuilder()
            .setMapValue(
                MapValue.newBuilder()
                    .putFields("leaf", evStr("depth-10"))
                    .putFields("leaf_null", evNull())
                    .build())
            .build();
    for (int d = 10; d >= 1; d--) {
      deep =
          Value.newBuilder()
              .setMapValue(
                  MapValue.newBuilder()
                      .putFields("level_" + d, deep)
                      .putFields("depth", evInt(d))
                      .build())
              .build();
    }

    com.google.events.cloud.firestore.v1.Document eventsDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/nested_and_empty"))
            .putFields("empty_map", emptyMap)
            .putFields("empty_array", emptyArray)
            .putFields("deep_root", deep)
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();
    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(eventData, 1001L, 0);

    assertTrue(parsed.getFieldsOrThrow("empty_map").hasMapValue());
    assertEquals(0, parsed.getFieldsOrThrow("empty_map").getMapValue().getFieldsCount());
    assertTrue(parsed.getFieldsOrThrow("empty_array").hasArrayValue());
    assertEquals(0, parsed.getFieldsOrThrow("empty_array").getArrayValue().getValuesCount());

    com.google.firestore.v1.Value cursor = parsed.getFieldsOrThrow("deep_root");
    for (int d = 1; d <= 10; d++) {
      assertEquals(d, cursor.getMapValue().getFieldsOrThrow("depth").getIntegerValue());
      cursor = cursor.getMapValue().getFieldsOrThrow("level_" + d);
    }
    assertEquals("depth-10", cursor.getMapValue().getFieldsOrThrow("leaf").getStringValue());
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.NULL_VALUE,
        cursor.getMapValue().getFieldsOrThrow("leaf_null").getValueTypeCase());
  }

  @Test
  public void testRoundTrip_heterogeneousArrayAndArrayOfMapsContainingArrays() throws Exception {
    Value heterogeneous =
        Value.newBuilder()
            .setArrayValue(
                ArrayValue.newBuilder()
                    .addValues(evNull())
                    .addValues(evBool(true))
                    .addValues(evInt(Long.MAX_VALUE))
                    .addValues(evDouble(Double.NaN))
                    .addValues(evStr("unicode-🚀"))
                    .addValues(evTs(-1L, 123_456_000))
                    .addValues(evBytes(new byte[] {0x00, (byte) 0xFF}))
                    .addValues(evGeo(37.7749, -122.4194))
                    .addValues(evRef(srcPath("other/ref1")))
                    .addValues(
                        Value.newBuilder()
                            .setMapValue(MapValue.newBuilder().putFields("nested", evBool(false)).build())
                            .build())
                    .build())
            .build();

    Value arrayOfMapsWithArrays =
        Value.newBuilder()
            .setArrayValue(
                ArrayValue.newBuilder()
                    .addValues(
                        Value.newBuilder()
                            .setMapValue(
                                MapValue.newBuilder()
                                    .putFields(
                                        "tags",
                                        Value.newBuilder()
                                            .setArrayValue(
                                                ArrayValue.newBuilder()
                                                    .addValues(evStr("t1"))
                                                    .addValues(evStr("t2"))
                                                    .build())
                                            .build())
                                    .putFields(
                                        "records",
                                        Value.newBuilder()
                                            .setArrayValue(
                                                ArrayValue.newBuilder()
                                                    .addValues(
                                                        Value.newBuilder()
                                                            .setMapValue(
                                                                MapValue.newBuilder()
                                                                    .putFields(
                                                                        "vals",
                                                                        Value.newBuilder()
                                                                            .setArrayValue(
                                                                                ArrayValue.newBuilder()
                                                                                    .addValues(evInt(10L))
                                                                                    .addValues(evNull())
                                                                                    .build())
                                                                            .build())
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .build())
                    .build())
            .build();

    com.google.events.cloud.firestore.v1.Document eventsDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/arrays"))
            .putFields("heterogeneous", heterogeneous)
            .putFields("array_of_maps", arrayOfMapsWithArrays)
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();
    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(eventData, 1002L, 0);

    com.google.firestore.v1.ArrayValue parsedHet =
        parsed.getFieldsOrThrow("heterogeneous").getArrayValue();
    assertEquals(10, parsedHet.getValuesCount());
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.NULL_VALUE,
        parsedHet.getValues(0).getValueTypeCase());
    assertTrue(Double.isNaN(parsedHet.getValues(3).getDoubleValue()));
    assertEquals(srcPath("other/ref1"), parsedHet.getValues(8).getReferenceValue());

    com.google.firestore.v1.ArrayValue innerVals =
        parsed
            .getFieldsOrThrow("array_of_maps")
            .getArrayValue()
            .getValues(0)
            .getMapValue()
            .getFieldsOrThrow("records")
            .getArrayValue()
            .getValues(0)
            .getMapValue()
            .getFieldsOrThrow("vals")
            .getArrayValue();
    assertEquals(2, innerVals.getValuesCount());
    assertEquals(10L, innerVals.getValues(0).getIntegerValue());
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.NULL_VALUE,
        innerVals.getValues(1).getValueTypeCase());
  }

  @Test
  public void testRoundTrip_wideAndLargeDocument() throws Exception {
    com.google.events.cloud.firestore.v1.Document.Builder builder =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/wide_and_large"));
    for (int i = 0; i < 120; i++) {
      builder.putFields(String.format("field_%03d", i), evInt(i));
    }
    String chunk100KiB = repeatAscii("eventarc-payload-", 100 * 1024);
    byte[] blob100KiB = deterministicBinary(100 * 1024);
    builder.putFields("large_str_1", evStr(chunk100KiB));
    builder.putFields("large_str_2", evStr(chunk100KiB));
    builder.putFields("large_str_3", evStr(chunk100KiB));
    builder.putFields("large_blob_1", evBytes(blob100KiB));
    builder.putFields("large_blob_2", evBytes(blob100KiB));

    com.google.events.cloud.firestore.v1.Document eventsDoc = builder.build();
    assertTrue(eventsDoc.getSerializedSize() >= 500 * 1024);
    assertTrue(eventsDoc.getSerializedSize() < 1024 * 1024);

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();
    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(eventData, 1003L, 0);

    assertEquals(125, parsed.getFieldsCount());
    assertEquals(119L, parsed.getFieldsOrThrow("field_119").getIntegerValue());
    assertEquals(chunk100KiB, parsed.getFieldsOrThrow("large_str_3").getStringValue());
    assertArrayEquals(blob100KiB, parsed.getFieldsOrThrow("large_blob_2").getBytesValue().toByteArray());
  }

  @Test
  public void testRoundTrip_specialFieldNames() throws Exception {
    Map<String, String> specialKeys = new LinkedHashMap<>();
    specialKeys.put("a.b.c", "dots");
    specialKeys.put("field with spaces", "spaces");
    specialKeys.put("日本語キー", "unicode");
    specialKeys.put("🔑", "emoji");
    specialKeys.put("$dollar", "dollar");
    specialKeys.put("back`tick", "backtick");
    specialKeys.put("slash/key", "slash");
    specialKeys.put("~tilde", "tilde");
    specialKeys.put("*star", "star");
    specialKeys.put("[bracket]", "bracket");

    com.google.events.cloud.firestore.v1.Document.Builder builder =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcPath("live_shapes/special_field_names"));
    for (Map.Entry<String, String> e : specialKeys.entrySet()) {
      builder.putFields(e.getKey(), evStr(e.getValue()));
    }

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(builder.build()).build();
    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(eventData, 1004L, 0);

    assertEquals(specialKeys.size(), parsed.getFieldsCount());
    for (Map.Entry<String, String> e : specialKeys.entrySet()) {
      assertEquals(e.getValue(), parsed.getFieldsOrThrow(e.getKey()).getStringValue());
    }
  }

  @Test
  public void testRoundTrip_specialDocumentAndCollectionIds_writeAndDelete() throws Exception {
    String longId = "live-long-id-" + repeatAscii("0123456789", 140);
    assertTrue(longId.getBytes(StandardCharsets.UTF_8).length >= 150);

    List<String> relPaths =
        Arrays.asList(
            "live_ids/doc with spaces",
            "live_ids/doc-日本語-العربية-🚀",
            "live_ids/url%20chars#hash?q=1+2&a=b",
            "live_ids/doc-v1.2.3..beta",
            "live_ids/12345",
            "live_ids/" + longId,
            "live_ids/prefix_ShadowJournal_suffix",
            "live_ids/_ShadowJournal_copy",
            "special col 日本語 +?#%20/doc1",
            "documents/doc_in_documents_col");

    for (int i = 0; i < relPaths.size(); i++) {
      String fullPath = srcPath(relPaths.get(i));

      // Write event
      reset(mockSink);
      com.google.events.cloud.firestore.v1.Document doc =
          com.google.events.cloud.firestore.v1.Document.newBuilder()
              .setName(fullPath)
              .putFields("id_check", evStr(relPaths.get(i)))
              .build();
      com.google.firestore.v1.Document parsed =
          dispatchWriteAndCapture(DocumentEventData.newBuilder().setValue(doc).build(), 2000L + i, 0);
      assertEquals(fullPath, parsed.getName());
      assertEquals(relPaths.get(i), parsed.getFieldsOrThrow("id_check").getStringValue());

      // Delete event (value unset, old_value populated)
      reset(mockSink);
      DocumentEventData deleteEvent = DocumentEventData.newBuilder().setOldValue(doc).build();
      OffsetDateTime delTime =
          OffsetDateTime.ofInstant(Instant.ofEpochSecond(3000L + i, 777), ZoneOffset.UTC);
      when(cloudEvent.getTime()).thenReturn(delTime);
      when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.deleted");
      when(cloudEvent.getData()).thenReturn(cloudEventData);
      when(cloudEventData.toBytes()).thenReturn(deleteEvent.toByteArray());

      function.accept(cloudEvent);

      ArgumentCaptor<com.google.firestore.v1.Document> nullDocCaptor =
          ArgumentCaptor.forClass(com.google.firestore.v1.Document.class);
      verify(mockSink)
          .process(
              eq(fullPath),
              eq(Timestamp.ofTimeSecondsAndNanos(3000L + i, 777)),
              nullDocCaptor.capture());
      assertNull(nullDocCaptor.getValue());
    }
  }

  @Test
  public void testRoundTrip_mutationUpdateTypeReplacementAndFieldRemoval() throws Exception {
    String fullPath = srcPath("live_shapes/mutating_doc");

    com.google.events.cloud.firestore.v1.Document oldDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(fullPath)
            .putFields("str_to_map", evStr("old-string"))
            .putFields("int_to_array", evInt(99L))
            .putFields("non_null_to_null", evStr("present"))
            .putFields("removed_field", evStr("gone"))
            .build();

    com.google.events.cloud.firestore.v1.Document newDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(fullPath)
            .putFields(
                "str_to_map",
                Value.newBuilder()
                    .setMapValue(MapValue.newBuilder().putFields("k", evStr("v")).build())
                    .build())
            .putFields(
                "int_to_array",
                Value.newBuilder()
                    .setArrayValue(
                        ArrayValue.newBuilder().addValues(evInt(1L)).addValues(evInt(2L)).build())
                    .build())
            .putFields("non_null_to_null", evNull())
            .build();

    DocumentEventData updateEvent =
        DocumentEventData.newBuilder()
            .setOldValue(oldDoc)
            .setValue(newDoc)
            .setUpdateMask(
                DocumentMask.newBuilder()
                    .addFieldPaths("str_to_map")
                    .addFieldPaths("int_to_array")
                    .addFieldPaths("non_null_to_null")
                    .addFieldPaths("removed_field")
                    .build())
            .build();

    com.google.firestore.v1.Document parsed =
        dispatchWriteAndCapture(updateEvent, 4000L, 123_456_789);

    assertEquals(3, parsed.getFieldsCount());
    assertFalse(parsed.containsFields("removed_field"));
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.MAP_VALUE,
        parsed.getFieldsOrThrow("str_to_map").getValueTypeCase());
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.ARRAY_VALUE,
        parsed.getFieldsOrThrow("int_to_array").getValueTypeCase());
    assertEquals(
        com.google.firestore.v1.Value.ValueTypeCase.NULL_VALUE,
        parsed.getFieldsOrThrow("non_null_to_null").getValueTypeCase());
  }

  @Test
  public void testRoundTrip_mutationUpdateToEmptyDocument_isWriteNotDelete() throws Exception {
    String fullPath = srcPath("live_shapes/cleared_to_empty");

    com.google.events.cloud.firestore.v1.Document oldDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(fullPath)
            .putFields("field_a", evStr("was-present"))
            .putFields("field_b", evInt(123L))
            .build();

    com.google.events.cloud.firestore.v1.Document emptyNewDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder().setName(fullPath).build();

    DocumentEventData updateEvent =
        DocumentEventData.newBuilder()
            .setOldValue(oldDoc)
            .setValue(emptyNewDoc)
            .setUpdateMask(
                DocumentMask.newBuilder().addFieldPaths("field_a").addFieldPaths("field_b").build())
            .build();

    com.google.firestore.v1.Document parsed = dispatchWriteAndCapture(updateEvent, 4100L, 0);
    assertEquals(fullPath, parsed.getName());
    assertEquals(0, parsed.getFieldsCount());
  }

  /**
   * End-to-end in-memory pipeline test: Eventarc {@link DocumentEventData} bytes -> {@link
   * LiveSinkFunction#accept(CloudEvent)} -> real {@link FirestoreSink} -> captured {@link
   * CommitRequest}.
   *
   * <p>Verifies that every Firestore value type (including vector maps, special doubles, invalid
   * UTF-8 bytes, special keys, and a {@code _ShadowJournal}-substring document ID) reaches {@link
   * FirestoreClient#commit(CommitRequest)} with zero wire-format loss, and explicitly verifies that
   * intra-database {@code reference_value} fields are rewritten to the destination project/database
   * while external references are preserved verbatim.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testEndToEnd_liveSinkIntoRealFirestoreSink_allTypesAndDocRefSemantics()
      throws Exception {
    FirestoreClient mockClient = mock(FirestoreClient.class);
    MigrationMetrics mockMetrics = mock(MigrationMetrics.class);
    ServerStreamingCallable<BatchGetDocumentsRequest, BatchGetDocumentsResponse> batchGetCallable =
        mock(ServerStreamingCallable.class);
    ServerStream<BatchGetDocumentsResponse> stream = mock(ServerStream.class);
    CommitResponse commitResp = mock(CommitResponse.class);

    BatchGetDocumentsResponse txResp =
        BatchGetDocumentsResponse.newBuilder()
            .setTransaction(ByteString.copyFromUtf8("live-e2e-tx"))
            .build();
    BatchGetDocumentsResponse missingJournal =
        BatchGetDocumentsResponse.newBuilder().setMissing("missing").build();
    when(stream.iterator()).thenReturn(Arrays.asList(txResp, missingJournal).iterator());
    lenient().when(mockClient.batchGetDocumentsCallable()).thenReturn(batchGetCallable);
    lenient().when(batchGetCallable.call(any(BatchGetDocumentsRequest.class))).thenReturn(stream);
    when(mockClient.commit(any(CommitRequest.class))).thenReturn(commitResp);
    when(commitResp.getCommitTime())
        .thenReturn(com.google.protobuf.Timestamp.newBuilder().setSeconds(5001L).build());

    FirestoreSink realSink = new FirestoreSink(mockClient, mockMetrics, DEST_PROJECT, DEST_DB);
    LiveSinkFunction liveFunction = new LiveSinkFunction(realSink);

    String relPath = "special col 日本語/doc_ShadowJournal_e2e";
    String srcDocPath = srcPath(relPath);
    String srcRefPath = srcPath("orgs/o1/items/i1");
    String externalRefPath =
        "projects/external-project/databases/external-db/documents/shared/doc1";
    byte[] rawBytes = new byte[] {0x00, (byte) 0xFF, (byte) 0xFE, (byte) 0x80};

    com.google.events.cloud.firestore.v1.Document eventsDoc =
        com.google.events.cloud.firestore.v1.Document.newBuilder()
            .setName(srcDocPath)
            .putFields("null_f", evNull())
            .putFields("bool_f", evBool(false))
            .putFields("int_f", evInt(Long.MIN_VALUE))
            .putFields("neg_zero_f", evDouble(-0.0))
            .putFields("nan_f", evDouble(Double.NaN))
            .putFields("str_f", evStr("🚀\n日本語"))
            .putFields("ts_f", evTs(-1L, 123_456_789))
            .putFields("bytes_f", evBytes(rawBytes))
            .putFields("geo_f", evGeo(-90.0, 180.0))
            .putFields("ref_f", evRef(srcRefPath))
            .putFields("external_ref_f", evRef(externalRefPath))
            .putFields("vec_f", evVector(0.25, -0.5, 0.75))
            .putFields("a.b.c", evStr("dotted-key"))
            .putFields(
                "arr_f",
                Value.newBuilder()
                    .setArrayValue(ArrayValue.newBuilder().addValues(evNull()).addValues(evInt(7L)).build())
                    .build())
            .putFields(
                "map_f",
                Value.newBuilder()
                    .setMapValue(MapValue.newBuilder().putFields("🔑", evBool(true)).build())
                    .build())
            .build();

    DocumentEventData eventData = DocumentEventData.newBuilder().setValue(eventsDoc).build();
    OffsetDateTime eventTime =
        OffsetDateTime.ofInstant(Instant.ofEpochSecond(5000L, 987_654_321), ZoneOffset.UTC);
    when(cloudEvent.getTime()).thenReturn(eventTime);
    when(cloudEvent.getType()).thenReturn("google.cloud.firestore.document.v1.written");
    when(cloudEvent.getData()).thenReturn(cloudEventData);
    when(cloudEventData.toBytes()).thenReturn(eventData.toByteArray());

    liveFunction.accept(cloudEvent);

    ArgumentCaptor<CommitRequest> commitCaptor = ArgumentCaptor.forClass(CommitRequest.class);
    verify(mockClient).commit(commitCaptor.capture());

    CommitRequest req = commitCaptor.getValue();
    assertEquals(2, req.getWritesCount());

    Write docWrite = req.getWrites(0);
    assertFalse(docWrite.hasUpdateMask());
    com.google.firestore.v1.Document committedDoc = docWrite.getUpdate();
    assertNoUnknownFields(committedDoc);

    // Document name and intra-DB reference_value rewritten to dest project/db; external ref preserved.
    assertEquals(destPath(relPath), committedDoc.getName());
    assertEquals(
        destPath("orgs/o1/items/i1"),
        committedDoc.getFieldsOrThrow("ref_f").getReferenceValue());
    assertEquals(
        externalRefPath,
        committedDoc.getFieldsOrThrow("external_ref_f").getReferenceValue());

    assertEquals(
        Double.doubleToRawLongBits(-0.0),
        Double.doubleToRawLongBits(committedDoc.getFieldsOrThrow("neg_zero_f").getDoubleValue()));
    assertTrue(Double.isNaN(committedDoc.getFieldsOrThrow("nan_f").getDoubleValue()));
    assertArrayEquals(rawBytes, committedDoc.getFieldsOrThrow("bytes_f").getBytesValue().toByteArray());
    assertEquals(-1L, committedDoc.getFieldsOrThrow("ts_f").getTimestampValue().getSeconds());
    assertEquals(123_456_789, committedDoc.getFieldsOrThrow("ts_f").getTimestampValue().getNanos());
    assertEquals(
        "__vector__",
        committedDoc.getFieldsOrThrow("vec_f").getMapValue().getFieldsOrThrow("__type__").getStringValue());
    assertEquals("dotted-key", committedDoc.getFieldsOrThrow("a.b.c").getStringValue());
    assertTrue(committedDoc.getFieldsOrThrow("map_f").getMapValue().getFieldsOrThrow("🔑").getBooleanValue());

    // Shadow journal entry written with exact nanosecond HWM from CloudEvent time.
    com.google.firestore.v1.Document journalDoc = req.getWrites(1).getUpdate();
    assertEquals(
        DEST_DOC_PREFIX + "_ShadowJournal/" + realSink.hashDocName(srcDocPath),
        journalDoc.getName());
    com.google.protobuf.Timestamp hwm = journalDoc.getFieldsOrThrow("hwm").getTimestampValue();
    assertEquals(5000L, hwm.getSeconds());
    assertEquals(987_654_321, hwm.getNanos());
  }
}
