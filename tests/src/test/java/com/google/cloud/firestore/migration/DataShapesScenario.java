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
import static org.junit.Assert.fail;

import com.google.cloud.Timestamp;
import com.google.cloud.firestore.Blob;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.FieldPath;
import com.google.cloud.firestore.FieldValue;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.GeoPoint;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reusable end-to-end integration test scenario exercising a wide variety of Firestore data shapes
 * across all three migration phases:
 *
 * <ol>
 *   <li>Before backfill (migrated via the Dataflow batch backfill pipeline)
 *   <li>During backfill (concurrent mutation/update HWM resolution)
 *   <li>After backfill (migrated via the Eventarc LiveSink Cloud Function)
 * </ol>
 */
public final class DataShapesScenario {

  static final String BEFORE_COLLECTION = "data_shapes_before";
  static final String DURING_COLLECTION = "data_shapes_during";
  static final String AFTER_COLLECTION = "data_shapes_after";
  static final String BEFORE_SPECIAL_IDS_COLLECTION = "data_shapes_ids_before";
  static final String AFTER_SPECIAL_IDS_COLLECTION = "data_shapes_ids_after";
  static final String SPECIAL_COLLECTION_ID = "special col 日本語 +?#%20";
  static final String DOCUMENTS_NAMED_COLLECTION = "documents";

  static final String LONG_DOC_ID = "long-doc-id-" + repeatAscii("0123456789abcdef", 140);

  static final List<String> SPECIAL_DOC_IDS =
      Collections.unmodifiableList(
          Arrays.asList(
              "doc with spaces",
              "doc-日本語-العربية-🚀",
              "url%20chars#hash?q=1+2&a=b",
              "doc-v1.2.3..beta-01",
              "12345",
              LONG_DOC_ID,
              // Guards against overly broad substring filtering (e.g., name.contains("_ShadowJournal"))
              // in backfill pipelines; only top-level /documents/_ShadowJournal/* should be excluded.
              "prefix_ShadowJournal_suffix"));

  private static final Map<String, String> SPECIAL_FIELD_VALUES;

  static {
    Map<String, String> keys = new LinkedHashMap<>();
    keys.put("a.b.c", "dots");
    keys.put("field with spaces", "spaces");
    keys.put("日本語キー", "cjk-key");
    keys.put("🔑", "emoji-key");
    keys.put("$dollar", "dollar");
    keys.put("back`tick", "backtick");
    keys.put("slash/key", "slash");
    keys.put("~tilde", "tilde");
    keys.put("*star", "star");
    keys.put("[bracket]", "bracket");
    SPECIAL_FIELD_VALUES = Collections.unmodifiableMap(keys);
  }

  private DataShapesScenario() {}

  /** Writes all pre-backfill data shapes to {@code srcFirestore} (migrated via Dataflow). */
  public static void writeBeforeBackfill(Firestore srcFirestore) throws Exception {
    System.out.println("[DataShapes] Writing BEFORE-backfill data shapes...");
    // Seed the target document referenced by ref_root so post-migration dereferencing succeeds.
    srcFirestore
        .collection("ref_targets")
        .document("root_target")
        .set(Collections.singletonMap("target", "ok"))
        .get();
    writeShapeSuite(srcFirestore, BEFORE_COLLECTION, BEFORE_SPECIAL_IDS_COLLECTION, "doc_before");

    // Seed docs that will be mutated DURING backfill to test HWM + full replacement semantics.
    srcFirestore
        .collection(BEFORE_COLLECTION)
        .document("mutation_during_target")
        .set(buildInitialMutationDoc())
        .get();

    Map<String, Object> nonEmpty = new HashMap<>();
    nonEmpty.put("field_to_clear", "initial-value");
    nonEmpty.put("count", 123L);
    srcFirestore
        .collection(BEFORE_COLLECTION)
        .document("empty_transition_target")
        .set(nonEmpty)
        .get();
  }

  /**
   * Mutates pre-existing docs and writes new edge-case shapes DURING backfill to verify concurrent
   * Dataflow + LiveSink HWM ordering and full-document update semantics.
   */
  public static void mutateDuringBackfill(Firestore srcFirestore) throws Exception {
    System.out.println("[DataShapes] Mutating data shapes DURING backfill...");

    // Replace field types (string -> map, int -> array, non-null -> null), remove a field, and add
    // a dotted special field name.
    Map<String, Object> replacedMap = new HashMap<>();
    replacedMap.put("replaced", true);
    replacedMap.put("phase", "during");

    srcFirestore
        .collection(BEFORE_COLLECTION)
        .document("mutation_during_target")
        .update(
            FieldPath.of("str_to_map"),
            replacedMap,
            FieldPath.of("int_to_array"),
            Arrays.asList("now", "an", "array", 2L),
            FieldPath.of("non_null_to_null"),
            null,
            FieldPath.of("to_be_removed"),
            FieldValue.delete(),
            FieldPath.of("a.b.c"),
            "added-during")
        .get();

    // Transition a populated document to an empty {} document during backfill.
    srcFirestore
        .collection(BEFORE_COLLECTION)
        .document("empty_transition_target")
        .set(Collections.emptyMap())
        .get();

    // Write a fresh complex document during backfill.
    srcFirestore
        .collection(DURING_COLLECTION)
        .document("during_scalars")
        .set(buildScalarsEdgeCasesDoc(srcFirestore))
        .get();
  }

  /**
   * Writes the full data-shapes suite AFTER backfill completes so every shape is verified through
   * the Eventarc LiveSink Cloud Function path.
   */
  public static void writeAfterBackfill(Firestore srcFirestore) throws Exception {
    System.out.println("[DataShapes] Writing AFTER-backfill (LiveSink) data shapes...");
    writeShapeSuite(srcFirestore, AFTER_COLLECTION, AFTER_SPECIAL_IDS_COLLECTION, "doc_after");

    // Live type replacement + field removal sequence via LiveSink.
    DocumentReference liveMutDoc =
        srcFirestore.collection(AFTER_COLLECTION).document("live_mutation_target");
    liveMutDoc.set(buildInitialMutationDoc()).get();

    Map<String, Object> replacedMap = new HashMap<>();
    replacedMap.put("replaced", true);
    replacedMap.put("phase", "after");

    liveMutDoc
        .update(
            FieldPath.of("str_to_map"),
            replacedMap,
            FieldPath.of("int_to_array"),
            Arrays.asList("live", "array", 3L),
            FieldPath.of("non_null_to_null"),
            null,
            FieldPath.of("to_be_removed"),
            FieldValue.delete(),
            FieldPath.of("a.b.c"),
            "added-after")
        .get();
  }

  /**
   * Verifies every document across before-backfill, during-backfill, and after-backfill phases in
   * {@code dstFirestore} against both {@code srcFirestore} and explicit shape assertions.
   */
  public static void verifyAll(Firestore srcFirestore, Firestore dstFirestore) throws Exception {
    System.out.println("[DataShapes] Verifying BEFORE-backfill (Dataflow) data shapes...");
    verifyShapeSuite(
        srcFirestore, dstFirestore, BEFORE_COLLECTION, BEFORE_SPECIAL_IDS_COLLECTION, "doc_before");
    verifyMutatedDoc(
        srcFirestore,
        dstFirestore,
        BEFORE_COLLECTION,
        "mutation_during_target",
        "during",
        "added-during");
    verifyEmptyDocument(srcFirestore, dstFirestore, BEFORE_COLLECTION, "empty_transition_target");

    System.out.println("[DataShapes] Verifying DURING-backfill data shapes...");
    verifyScalarsDoc(srcFirestore, dstFirestore, DURING_COLLECTION, "during_scalars");

    System.out.println("[DataShapes] Verifying AFTER-backfill (LiveSink) data shapes...");
    verifyShapeSuite(
        srcFirestore, dstFirestore, AFTER_COLLECTION, AFTER_SPECIAL_IDS_COLLECTION, "doc_after");
    verifyMutatedDoc(
        srcFirestore,
        dstFirestore,
        AFTER_COLLECTION,
        "live_mutation_target",
        "after",
        "added-after");

    System.out.println("[DataShapes] All data shapes verified successfully!");
  }

  private static void writeShapeSuite(
      Firestore srcFirestore,
      String collection,
      String specialIdsCollection,
      String specialCollectionDocId)
      throws Exception {
    srcFirestore
        .collection(collection)
        .document("scalars_edge_cases")
        .set(buildScalarsEdgeCasesDoc(srcFirestore))
        .get();
    srcFirestore
        .collection(collection)
        .document("empty_doc")
        .set(Collections.emptyMap())
        .get();
    srcFirestore
        .collection(collection)
        .document("empty_containers")
        .set(buildEmptyContainersDoc())
        .get();
    srcFirestore
        .collection(collection)
        .document("deeply_nested_map")
        .set(buildDeeplyNestedMapDoc())
        .get();
    srcFirestore
        .collection(collection)
        .document("complex_arrays")
        .set(buildComplexArraysDoc(srcFirestore))
        .get();
    srcFirestore
        .collection(collection)
        .document("wide_doc")
        .set(buildWideDoc())
        .get();
    srcFirestore
        .collection(collection)
        .document("large_500kib_doc")
        .set(buildLarge500KiBDoc())
        .get();
    srcFirestore
        .collection(collection)
        .document("special_field_names")
        .set(buildSpecialFieldNamesDoc())
        .get();

    for (String docId : SPECIAL_DOC_IDS) {
      Map<String, Object> payload = new HashMap<>();
      payload.put("doc_id", docId);
      payload.put("utf8_bytes", (long) docId.getBytes(StandardCharsets.UTF_8).length);
      srcFirestore.collection(specialIdsCollection).document(docId).set(payload).get();
    }

    Map<String, Object> specialColDoc = new HashMap<>();
    specialColDoc.put("collection", SPECIAL_COLLECTION_ID);
    specialColDoc.put("marker", specialCollectionDocId);
    srcFirestore
        .collection(SPECIAL_COLLECTION_ID)
        .document(specialCollectionDocId)
        .set(specialColDoc)
        .get();

    Map<String, Object> documentsColDoc = new HashMap<>();
    documentsColDoc.put("collection", DOCUMENTS_NAMED_COLLECTION);
    documentsColDoc.put("marker", specialCollectionDocId);
    srcFirestore
        .collection(DOCUMENTS_NAMED_COLLECTION)
        .document(specialCollectionDocId)
        .set(documentsColDoc)
        .get();
  }

  private static void verifyShapeSuite(
      Firestore srcFirestore,
      Firestore dstFirestore,
      String collection,
      String specialIdsCollection,
      String specialCollectionDocId)
      throws Exception {
    verifyScalarsDoc(srcFirestore, dstFirestore, collection, "scalars_edge_cases");
    verifyEmptyDocument(srcFirestore, dstFirestore, collection, "empty_doc");

    for (String docId :
        Arrays.asList(
            "empty_containers",
            "deeply_nested_map",
            "complex_arrays",
            "wide_doc",
            "large_500kib_doc",
            "special_field_names")) {
      DocumentSnapshot src = srcFirestore.collection(collection).document(docId).get().get();
      DocumentSnapshot dst = dstFirestore.collection(collection).document(docId).get().get();
      assertDocumentsEqual(collection + "/" + docId, src, dst, dstFirestore);
    }

    // Explicit structural assertions beyond source-vs-dest parity.
    DocumentSnapshot dstWide = dstFirestore.collection(collection).document("wide_doc").get().get();
    assertNotNull(dstWide.getData());
    assertEquals(120, dstWide.getData().size());

    DocumentSnapshot dstSpecialFields =
        dstFirestore.collection(collection).document("special_field_names").get().get();
    for (Map.Entry<String, String> entry : SPECIAL_FIELD_VALUES.entrySet()) {
      assertEquals(
          "Special field " + entry.getKey(),
          entry.getValue(),
          dstSpecialFields.get(FieldPath.of(entry.getKey())));
    }

    for (String docId : SPECIAL_DOC_IDS) {
      DocumentSnapshot src =
          srcFirestore.collection(specialIdsCollection).document(docId).get().get();
      DocumentSnapshot dst =
          dstFirestore.collection(specialIdsCollection).document(docId).get().get();
      assertDocumentsEqual(specialIdsCollection + "/" + docId, src, dst, dstFirestore);
      assertEquals(docId, dst.getString("doc_id"));
    }

    assertDocumentsEqual(
        SPECIAL_COLLECTION_ID + "/" + specialCollectionDocId,
        srcFirestore.collection(SPECIAL_COLLECTION_ID).document(specialCollectionDocId).get().get(),
        dstFirestore.collection(SPECIAL_COLLECTION_ID).document(specialCollectionDocId).get().get(),
        dstFirestore);

    assertDocumentsEqual(
        DOCUMENTS_NAMED_COLLECTION + "/" + specialCollectionDocId,
        srcFirestore
            .collection(DOCUMENTS_NAMED_COLLECTION)
            .document(specialCollectionDocId)
            .get()
            .get(),
        dstFirestore
            .collection(DOCUMENTS_NAMED_COLLECTION)
            .document(specialCollectionDocId)
            .get()
            .get(),
        dstFirestore);
  }

  private static void verifyScalarsDoc(
      Firestore srcFirestore, Firestore dstFirestore, String collection, String docId)
      throws Exception {
    DocumentSnapshot src = srcFirestore.collection(collection).document(docId).get().get();
    DocumentSnapshot dst = dstFirestore.collection(collection).document(docId).get().get();
    assertDocumentsEqual(collection + "/" + docId, src, dst, dstFirestore);

    assertTrue(dst.contains("null_top"));
    assertNull(dst.get("null_top"));
    assertEquals(Boolean.TRUE, dst.getBoolean("bool_true"));
    assertEquals(Boolean.FALSE, dst.getBoolean("bool_false"));
    assertEquals(Long.valueOf(Long.MIN_VALUE), dst.getLong("int_min"));
    assertEquals(Long.valueOf(Long.MAX_VALUE), dst.getLong("int_max"));
    assertTrue("dbl_nan must be NaN", Double.isNaN(dst.getDouble("dbl_nan")));
    assertEquals(Double.POSITIVE_INFINITY, dst.getDouble("dbl_pos_inf"), 0.0);
    assertEquals(Double.NEGATIVE_INFINITY, dst.getDouble("dbl_neg_inf"), 0.0);
    assertEquals("🚀🔥👨‍👩‍👧‍👦", dst.getString("str_emoji_zwj"));
    assertEquals("e\u0301", dst.getString("str_combining_nfd"));
    assertEquals("\u00e9", dst.getString("str_composed_nfc"));
    assertEquals(100 * 1024, dst.getString("str_large_100kib").length());
    assertEquals(Timestamp.ofTimeSecondsAndNanos(0L, 0), dst.getTimestamp("ts_epoch"));
    assertEquals(
        Timestamp.ofTimeSecondsAndNanos(-1L, 123_456_000), dst.getTimestamp("ts_pre_epoch"));
    assertEquals(
        Timestamp.ofTimeSecondsAndNanos(32_503_679_999L, 999_999_000),
        dst.getTimestamp("ts_far_future"));
    assertEquals(0, dst.getBlob("bytes_empty").toBytes().length);
    assertEquals(100 * 1024, dst.getBlob("bytes_large_100kib").toBytes().length);
    assertEquals(new GeoPoint(-90.0, -180.0), dst.getGeoPoint("geo_min"));
    assertEquals(new GeoPoint(90.0, 180.0), dst.getGeoPoint("geo_max"));

    // DocumentReference assertions: intra-DB references must be rewritten to the destination
    // project/database and be directly dereferenceable via dstRootRef.get().
    DocumentReference dstRootRef = (DocumentReference) dst.get("ref_root");
    assertNotNull(dstRootRef);
    assertEquals("ref_targets/root_target", dstRootRef.getPath());
    assertEquals(
        dstFirestore.document("ref_targets/root_target").toString(), dstRootRef.toString());
    assertTrue(
        "Rewritten ref_root must be dereferenceable in destination DB",
        dstRootRef.get().get().exists());

    DocumentReference dstNestedRef = (DocumentReference) dst.get("ref_deep_subcollection");
    assertNotNull(dstNestedRef);
    assertEquals("orgs/org1/teams/team2/members/member3", dstNestedRef.getPath());
    assertEquals(
        dstFirestore.document("orgs/org1/teams/team2/members/member3").toString(),
        dstNestedRef.toString());

    // Vector embedding wire-format map assertion.
    @SuppressWarnings("unchecked")
    Map<String, Object> dstVec = (Map<String, Object>) dst.get("vector_small");
    assertNotNull(dstVec);
    assertEquals("__vector__", dstVec.get("__type__"));
    assertEquals(Arrays.asList(0.1, -0.25, 0.5, 0.0, 1.0), dstVec.get("value"));
  }

  private static void verifyEmptyDocument(
      Firestore srcFirestore, Firestore dstFirestore, String collection, String docId)
      throws Exception {
    DocumentSnapshot src = srcFirestore.collection(collection).document(docId).get().get();
    DocumentSnapshot dst = dstFirestore.collection(collection).document(docId).get().get();
    assertTrue("Source empty doc must exist: " + collection + "/" + docId, src.exists());
    assertTrue("Destination empty doc must exist: " + collection + "/" + docId, dst.exists());
    assertNotNull(dst.getData());
    assertTrue("Destination empty doc must have zero fields", dst.getData().isEmpty());
  }

  @SuppressWarnings("unchecked")
  private static void verifyMutatedDoc(
      Firestore srcFirestore,
      Firestore dstFirestore,
      String collection,
      String docId,
      String expectedPhase,
      String expectedDottedVal)
      throws Exception {
    DocumentSnapshot src = srcFirestore.collection(collection).document(docId).get().get();
    DocumentSnapshot dst = dstFirestore.collection(collection).document(docId).get().get();
    assertDocumentsEqual(collection + "/" + docId, src, dst, dstFirestore);

    assertFalse("Removed field must not exist in destination", dst.contains("to_be_removed"));
    assertTrue("non_null_to_null must exist as explicit null", dst.contains("non_null_to_null"));
    assertNull(dst.get("non_null_to_null"));
    Map<String, Object> replacedMap = (Map<String, Object>) dst.get("str_to_map");
    assertNotNull(replacedMap);
    assertEquals(expectedPhase, replacedMap.get("phase"));
    assertTrue(dst.get("int_to_array") instanceof List);
    assertEquals(expectedDottedVal, dst.get(FieldPath.of("a.b.c")));
    assertEquals("keep", dst.getString("unchanged"));
  }

  private static Map<String, Object> buildInitialMutationDoc() {
    Map<String, Object> doc = new HashMap<>();
    doc.put("str_to_map", "initial-string");
    doc.put("int_to_array", 42L);
    doc.put("non_null_to_null", "initially-non-null");
    doc.put("to_be_removed", "remove-me");
    doc.put("unchanged", "keep");
    return doc;
  }

  private static Map<String, Object> buildScalarsEdgeCasesDoc(Firestore srcFirestore) {
    Map<String, Object> doc = new HashMap<>();
    // Null & booleans
    doc.put("null_top", null);
    doc.put("bool_true", true);
    doc.put("bool_false", false);

    // Integers
    doc.put("int_zero", 0L);
    doc.put("int_neg_one", -1L);
    doc.put("int_min", Long.MIN_VALUE);
    doc.put("int_max", Long.MAX_VALUE);

    // Doubles
    doc.put("dbl_pos_zero", 0.0);
    doc.put("dbl_neg_zero", -0.0);
    doc.put("dbl_nan", Double.NaN);
    doc.put("dbl_pos_inf", Double.POSITIVE_INFINITY);
    doc.put("dbl_neg_inf", Double.NEGATIVE_INFINITY);
    doc.put("dbl_min", Double.MIN_VALUE);
    doc.put("dbl_max", Double.MAX_VALUE);
    doc.put("dbl_pi", 3.141592653589793);

    // Strings
    doc.put("str_empty", "");
    doc.put("str_whitespace", "   \t\n\r\n  ");
    doc.put("str_cjk", "日本語テスト中文한국어");
    doc.put("str_arabic_rtl", "مرحبا بالعالم");
    doc.put("str_combining_nfd", "e\u0301");
    doc.put("str_composed_nfc", "\u00e9");
    doc.put("str_emoji_zwj", "🚀🔥👨‍👩‍👧‍👦");
    doc.put("str_multiline", "line1\nline2\r\n\ttab\\slash\"quote'");
    doc.put("str_json", "{\"a\":1,\"b\":[true,null]}");
    doc.put("str_xml", "<root attr=\"v\">&amp;</root>");
    doc.put("str_path_like", "projects/foo/databases/(default)/documents/a/b.c/../d");
    doc.put("str_large_100kib", repeatAscii("0123456789abcdef", 100 * 1024));

    // Timestamps
    doc.put("ts_epoch", Timestamp.ofTimeSecondsAndNanos(0L, 0));
    doc.put("ts_pre_epoch", Timestamp.ofTimeSecondsAndNanos(-1L, 123_456_000));
    doc.put("ts_micros", Timestamp.ofTimeSecondsAndNanos(1_700_000_000L, 123_456_000));
    doc.put("ts_far_future", Timestamp.ofTimeSecondsAndNanos(32_503_679_999L, 999_999_000));

    // Bytes / Blobs
    doc.put("bytes_empty", Blob.fromBytes(new byte[0]));
    doc.put(
        "bytes_invalid_utf8",
        Blob.fromBytes(
            new byte[] {
              0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xC0, (byte) 0xAF, (byte) 0xFE, (byte) 0xFF, 0x00
            }));
    doc.put("bytes_large_100kib", Blob.fromBytes(deterministicBinary(100 * 1024)));

    // GeoPoints
    doc.put("geo_origin", new GeoPoint(0.0, 0.0));
    doc.put("geo_max", new GeoPoint(90.0, 180.0));
    doc.put("geo_min", new GeoPoint(-90.0, -180.0));
    doc.put("geo_high_prec", new GeoPoint(37.42209361234567, -122.08392209876543));

    // DocumentReferences (root + deeply nested subcollection, plus nested in map)
    DocumentReference rootRef = srcFirestore.collection("ref_targets").document("root_target");
    DocumentReference deepRef =
        srcFirestore
            .collection("orgs")
            .document("org1")
            .collection("teams")
            .document("team2")
            .collection("members")
            .document("member3");
    doc.put("ref_root", rootRef);
    doc.put("ref_deep_subcollection", deepRef);
    Map<String, Object> refMap = new HashMap<>();
    refMap.put("nested_ref", deepRef);
    doc.put("ref_in_map", refMap);

    // Firestore v1 wire-format vector embeddings (__type__: "__vector__", value: double[])
    // Compatible with google-cloud-firestore 3.17.0 (pre-VectorValue SDK).
    doc.put("vector_small", buildVectorMap(0.1, -0.25, 0.5, 0.0, 1.0));
    double[] vec64 = new double[64];
    for (int i = 0; i < vec64.length; i++) {
      vec64[i] = (i - 32) * 0.03125;
    }
    doc.put("vector_64dim", buildVectorMap(vec64));

    return doc;
  }

  private static Map<String, Object> buildVectorMap(double... values) {
    List<Double> list = new ArrayList<>(values.length);
    for (double v : values) {
      list.add(v);
    }
    Map<String, Object> vectorMap = new HashMap<>();
    vectorMap.put("__type__", "__vector__");
    vectorMap.put("value", list);
    return vectorMap;
  }

  private static Map<String, Object> buildEmptyContainersDoc() {
    Map<String, Object> doc = new HashMap<>();
    doc.put("empty_map", Collections.emptyMap());
    doc.put("empty_array", Collections.emptyList());

    Map<String, Object> mapWithEmptyArray = new HashMap<>();
    mapWithEmptyArray.put("arr", Collections.emptyList());
    mapWithEmptyArray.put("inner_null", null);
    doc.put("map_with_empty_array", mapWithEmptyArray);

    doc.put("array_with_empty_map", Collections.singletonList(Collections.emptyMap()));
    return doc;
  }

  private static Map<String, Object> buildDeeplyNestedMapDoc() {
    Map<String, Object> current = new HashMap<>();
    current.put("leaf_str", "depth-10-leaf");
    current.put("leaf_int", 10L);
    current.put("leaf_null", null);
    current.put("leaf_blob", Blob.fromBytes(new byte[] {0x00, (byte) 0xFF}));

    for (int depth = 10; depth >= 1; depth--) {
      Map<String, Object> wrapper = new HashMap<>();
      wrapper.put("level_" + depth, current);
      wrapper.put("depth_marker", (long) depth);
      current = wrapper;
    }

    Map<String, Object> doc = new HashMap<>();
    doc.put("root", current);
    return doc;
  }

  private static Map<String, Object> buildComplexArraysDoc(Firestore srcFirestore) {
    Map<String, Object> innerMap = new HashMap<>();
    innerMap.put("k", "v");
    innerMap.put("n", null);

    List<Object> heterogeneous =
        Arrays.asList(
            null,
            true,
            false,
            0L,
            Long.MAX_VALUE,
            3.141592653589793,
            Double.NaN,
            "",
            "🚀",
            Timestamp.ofTimeSecondsAndNanos(-1L, 123_456_000),
            Blob.fromBytes(new byte[] {0x00, (byte) 0xFF}),
            new GeoPoint(-90.0, 180.0),
            srcFirestore.collection("ref_targets").document("root_target"),
            innerMap);

    Map<String, Object> deepRecord = new HashMap<>();
    deepRecord.put("scores", Arrays.asList(1L, 2.5, null));

    Map<String, Object> itemWithArrays = new HashMap<>();
    itemWithArrays.put("tags", Arrays.asList("alpha", "beta"));
    itemWithArrays.put("nested", Collections.singletonList(deepRecord));

    Map<String, Object> doc = new HashMap<>();
    doc.put("heterogeneous", heterogeneous);
    doc.put("array_of_maps_with_arrays", Arrays.asList(itemWithArrays, Collections.emptyMap()));
    return doc;
  }

  private static Map<String, Object> buildWideDoc() {
    Map<String, Object> doc = new HashMap<>();
    for (int i = 0; i < 120; i++) {
      String key = String.format("field_%03d", i);
      switch (i % 6) {
        case 0:
          doc.put(key, "value-" + i);
          break;
        case 1:
          doc.put(key, i * 1000L);
          break;
        case 2:
          doc.put(key, i * 0.125);
          break;
        case 3:
          doc.put(key, i % 2 == 0);
          break;
        case 4:
          doc.put(key, null);
          break;
        default:
          doc.put(key, Blob.fromBytes(new byte[] {(byte) i, 0x00, (byte) 0xFF}));
          break;
      }
    }
    return doc;
  }

  private static Map<String, Object> buildLarge500KiBDoc() {
    String str100KiB = repeatAscii("large-integration-string-", 100 * 1024);
    Blob blob100KiB = Blob.fromBytes(deterministicBinary(100 * 1024));
    Map<String, Object> doc = new HashMap<>();
    doc.put("str_part_1", str100KiB);
    doc.put("str_part_2", str100KiB);
    doc.put("str_part_3", str100KiB);
    doc.put("blob_part_1", blob100KiB);
    doc.put("blob_part_2", blob100KiB);
    return doc;
  }

  private static Map<String, Object> buildSpecialFieldNamesDoc() {
    Map<String, Object> doc = new HashMap<>();
    Map<String, Object> nested = new HashMap<>();
    for (Map.Entry<String, String> entry : SPECIAL_FIELD_VALUES.entrySet()) {
      doc.put(entry.getKey(), entry.getValue());
      nested.put(entry.getKey(), "nested-" + entry.getValue());
    }
    doc.put("nested_special_map", nested);
    return doc;
  }

  private static void assertDocumentsEqual(
      String label,
      DocumentSnapshot expectedSrc,
      DocumentSnapshot actualDst,
      Firestore dstFirestore) {
    assertTrue("Source document must exist: " + label, expectedSrc.exists());
    assertTrue("Destination document must exist: " + label, actualDst.exists());
    assertValueEquals(label, expectedSrc.getData(), actualDst.getData(), dstFirestore);
  }

  @SuppressWarnings("unchecked")
  private static void assertValueEquals(
      String path, Object expected, Object actual, Firestore dstFirestore) {
    if (expected == null) {
      assertNull("Expected null at " + path, actual);
      return;
    }
    assertNotNull("Unexpected null at " + path, actual);

    if (expected instanceof Double && actual instanceof Double) {
      double e = (Double) expected;
      double a = (Double) actual;
      if (Double.isNaN(e)) {
        assertTrue("Expected NaN at " + path + ", got " + a, Double.isNaN(a));
      } else {
        assertEquals(
            "Double bit mismatch at " + path + " (expected=" + e + ", actual=" + a + ")",
            Double.doubleToRawLongBits(e),
            Double.doubleToRawLongBits(a));
      }
      return;
    }

    if (expected instanceof Blob && actual instanceof Blob) {
      assertArrayEquals(
          "Blob mismatch at " + path, ((Blob) expected).toBytes(), ((Blob) actual).toBytes());
      return;
    }

    if (expected instanceof DocumentReference && actual instanceof DocumentReference) {
      DocumentReference eRef = (DocumentReference) expected;
      DocumentReference aRef = (DocumentReference) actual;
      assertEquals("DocumentReference relative path mismatch at " + path, eRef.getPath(), aRef.getPath());
      assertEquals(
          "DocumentReference should be rewritten to destination DB at " + path,
          dstFirestore.document(eRef.getPath()).toString(),
          aRef.toString());
      return;
    }

    if (expected instanceof Map && actual instanceof Map) {
      Map<String, Object> eMap = (Map<String, Object>) expected;
      Map<String, Object> aMap = (Map<String, Object>) actual;
      assertEquals("Map keys mismatch at " + path, eMap.keySet(), aMap.keySet());
      for (Map.Entry<String, Object> entry : eMap.entrySet()) {
        assertValueEquals(
            path + "." + entry.getKey(), entry.getValue(), aMap.get(entry.getKey()), dstFirestore);
      }
      return;
    }

    if (expected instanceof List && actual instanceof List) {
      List<Object> eList = (List<Object>) expected;
      List<Object> aList = (List<Object>) actual;
      assertEquals("List size mismatch at " + path, eList.size(), aList.size());
      for (int i = 0; i < eList.size(); i++) {
        assertValueEquals(path + "[" + i + "]", eList.get(i), aList.get(i), dstFirestore);
      }
      return;
    }

    if (!expected.equals(actual)) {
      fail(
          "Value mismatch at "
              + path
              + ": expected <"
              + expected
              + "> ("
              + expected.getClass().getSimpleName()
              + ") but was <"
              + actual
              + "> ("
              + actual.getClass().getSimpleName()
              + ")");
    }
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
}
