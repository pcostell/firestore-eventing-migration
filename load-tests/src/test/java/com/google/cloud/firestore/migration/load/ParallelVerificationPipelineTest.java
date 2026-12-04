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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import com.google.firestore.v1.ArrayValue;
import com.google.firestore.v1.Cursor;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.MapValue;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RunQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import com.google.firestore.v1.Value;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;

public class ParallelVerificationPipelineTest {

    @Rule public final transient TestPipeline pipeline = TestPipeline.create();

    @Test
    public void testGetShardId() {
        Document doc1 = Document.newBuilder()
                .setName("projects/p1/databases/d1/documents/coll1/doc1")
                .build();
        Document doc2 = Document.newBuilder()
                .setName("projects/p2/databases/d2/documents/coll1/doc1")
                .build();

        int shard1 = ParallelVerificationPipeline.getShardId(doc1);
        int shard2 = ParallelVerificationPipeline.getShardId(doc2);

        assertEquals("Shards should be equal for same relative path", shard1, shard2);
        assertTrue(shard1 >= 0 && shard1 < ParallelVerificationPipeline.NUM_SHARDS);
    }

    @Test
    public void testHashContent_consistentAcrossDifferentDbPrefixes() {
        Document doc1 = Document.newBuilder()
                .setName("projects/src-p/databases/src-db/documents/coll/doc1")
                .putFields("field1", Value.newBuilder().setStringValue("value1").build())
                .build();
        Document doc2 = Document.newBuilder()
                .setName("projects/dst-p/databases/dst-db/documents/coll/doc1")
                .putFields("field1", Value.newBuilder().setStringValue("value1").build())
                .build();

        assertEquals("Hashes should be equal for same relative path and content",
                ParallelVerificationPipeline.hashContent(doc1),
                ParallelVerificationPipeline.hashContent(doc2));
    }

    @Test
    public void testHashContent_includesDocumentPathAndPreventsStructuralCollisions() {
        // Different paths with identical fields must produce distinct hashes
        Document d1 = Document.newBuilder()
                .setName("projects/p1/databases/d1/documents/coll/doc1")
                .putFields("f", Value.newBuilder().setStringValue("same").build())
                .build();
        Document d2 = Document.newBuilder()
                .setName("projects/p1/databases/d1/documents/coll/doc2")
                .putFields("f", Value.newBuilder().setStringValue("same").build())
                .build();
        assertNotEquals(
                ParallelVerificationPipeline.hashContent(d1),
                ParallelVerificationPipeline.hashContent(d2));

        // Framed array elements prevent ["ab", "c"] == ["a", "bc"] collisions
        Document arrA = Document.newBuilder()
                .setName("projects/p1/databases/d1/documents/coll/arr")
                .putFields("a", Value.newBuilder().setArrayValue(ArrayValue.newBuilder()
                        .addValues(Value.newBuilder().setStringValue("ab"))
                        .addValues(Value.newBuilder().setStringValue("c"))).build())
                .build();
        Document arrB = Document.newBuilder()
                .setName("projects/p1/databases/d1/documents/coll/arr")
                .putFields("a", Value.newBuilder().setArrayValue(ArrayValue.newBuilder()
                        .addValues(Value.newBuilder().setStringValue("a"))
                        .addValues(Value.newBuilder().setStringValue("bc"))).build())
                .build();
        assertNotEquals(
                ParallelVerificationPipeline.hashContent(arrA),
                ParallelVerificationPipeline.hashContent(arrB));
    }

    @Test
    public void testShardMetricsCombineFn_modularSumDoesNotCancelIdenticalHashes() {
        ParallelVerificationPipeline.ShardMetricsCombineFn combiner =
                new ParallelVerificationPipeline.ShardMetricsCombineFn();
        BigInteger h = BigInteger.valueOf(123456789L);

        ParallelVerificationPipeline.ShardMetricsAccum acc = combiner.createAccumulator();
        combiner.addInput(acc, KV.of(1L, h));
        combiner.addInput(acc, KV.of(1L, h));

        ParallelVerificationPipeline.ShardMetrics out = combiner.extractOutput(acc);
        assertEquals(2L, out.count);
        assertNotEquals("Identical hashes must not XOR-cancel to zero", "0", out.hash);
        assertEquals(h.add(h).toString(16), out.hash);
    }

    @Test
    public void testBuildPartitionQueryRequest_fullDatabaseUsesKindlessAllDescendants() {
        for (String fullDbArg : new String[]{null, "", "   ", "*"}) {
            PartitionQueryRequest req =
                    ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", fullDbArg, null);
            assertEquals("projects/p1/databases/d1/documents", req.getParent());
            assertEquals(1, req.getStructuredQuery().getFromCount());
            assertEquals("", req.getStructuredQuery().getFrom(0).getCollectionId());
            assertTrue(req.getStructuredQuery().getFrom(0).getAllDescendants());
            assertEquals("__name__", req.getStructuredQuery().getOrderBy(0).getField().getFieldPath());
        }
    }

    @Test
    public void testBuildRunQueryRequests_preservesReadTimeAcrossZeroAndMultipleCursors() {
        Timestamp readTime = Timestamp.newBuilder().setSeconds(1700000000L).setNanos(500000).build();
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "named-db", null, readTime);

        // Zero cursors -> 1 full-scan RunQueryRequest preserving readTime
        List<RunQueryRequest> single =
                ParallelVerificationPipeline.buildRunQueryRequests(partReq, Collections.emptyList());
        assertEquals(1, single.size());
        assertEquals("projects/p1/databases/named-db/documents", single.get(0).getParent());
        assertTrue(single.get(0).hasReadTime());
        assertEquals(readTime, single.get(0).getReadTime());
        assertFalse(single.get(0).getStructuredQuery().hasStartAt());
        assertFalse(single.get(0).getStructuredQuery().hasEndAt());

        // Two cursors -> 3 bounded RunQueryRequests: (-inf, c0), [c0, c1), [c1, +inf)
        Cursor c0 = Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue("projects/p1/databases/named-db/documents/a/1")).build();
        Cursor c1 = Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue("projects/p1/databases/named-db/documents/m/1")).build();
        List<RunQueryRequest> partitioned =
                ParallelVerificationPipeline.buildRunQueryRequests(partReq, Arrays.asList(c0, c1));
        assertEquals(3, partitioned.size());
        for (RunQueryRequest rq : partitioned) {
            assertEquals(readTime, rq.getReadTime());
        }
        assertFalse(partitioned.get(0).getStructuredQuery().hasStartAt());
        assertTrue(partitioned.get(0).getStructuredQuery().hasEndAt());
        assertTrue(partitioned.get(0).getStructuredQuery().getEndAt().getBefore());
        assertTrue(partitioned.get(1).getStructuredQuery().hasStartAt());
        assertTrue(partitioned.get(1).getStructuredQuery().getStartAt().getBefore());
        assertTrue(partitioned.get(1).getStructuredQuery().hasEndAt());
        assertTrue(partitioned.get(1).getStructuredQuery().getEndAt().getBefore());
        assertTrue(partitioned.get(2).getStructuredQuery().hasStartAt());
        assertFalse(partitioned.get(2).getStructuredQuery().hasEndAt());
    }

    @Test
    public void testBuildVerificationReport_deterministicOrderedOutputWithDiffs() {
        Document src1 = Document.newBuilder()
                .setName("projects/src-p/databases/src-db/documents/users/u1")
                .putFields("k", Value.newBuilder().setStringValue("same").build())
                .build();
        Document dst1 = Document.newBuilder()
                .setName("projects/dst-p/databases/dst-db/documents/users/u1")
                .putFields("k", Value.newBuilder().setStringValue("same").build())
                .build();
        Document src2 = Document.newBuilder()
                .setName("projects/src-p/databases/src-db/documents/users/u2")
                .putFields("k", Value.newBuilder().setStringValue("v1").build())
                .build();
        Document dst2 = Document.newBuilder()
                .setName("projects/dst-p/databases/dst-db/documents/users/u2")
                .putFields("k", Value.newBuilder().setStringValue("v2").build())
                .build();

        PCollection<Document> srcDocs = pipeline.apply("Src", Create.of(src1, src2));
        PCollection<Document> dstDocs = pipeline.apply("Dst", Create.of(dst1, dst2));

        PCollection<String> report = ParallelVerificationPipeline.buildVerificationReport(pipeline, srcDocs, dstDocs);

        PAssert.that(report).satisfies(lines -> {
            List<String> list = new ArrayList<>();
            lines.forEach(list::add);
            int headerIdx = -1;
            int manifestIdx = -1;
            int diffHeaderIdx = -1;
            int mismatchIdx = -1;
            for (int i = 0; i < list.size(); i++) {
                String line = list.get(i);
                if (line.contains("MIGRATION LOAD TEST VERIFICATION REPORT")) headerIdx = i;
                if (line.contains("COMPLETE SHARDED MANIFEST BREAKDOWN")) manifestIdx = i;
                if (line.contains("DETAILED MISMATCHING DOCUMENT SAMPLES")) diffHeaderIdx = i;
                if (line.startsWith("MISMATCH: users/u2")) mismatchIdx = i;
            }
            assertTrue("Header missing", headerIdx >= 0);
            assertTrue("Manifest must follow header", manifestIdx > headerIdx);
            assertTrue("Diff section must follow manifest", diffHeaderIdx > manifestIdx);
            assertTrue("Mismatch line must follow diff header", mismatchIdx > diffHeaderIdx);
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    public void testIsShadowJournalDocument_excludesRootOnly() {
        assertTrue(ParallelVerificationPipeline.isShadowJournalDocument(
                "projects/p1/databases/d1/documents/_ShadowJournal/abc123"));
        assertFalse(ParallelVerificationPipeline.isShadowJournalDocument(
                "projects/p1/databases/d1/documents/users/u1/_ShadowJournal/doc1"));
        assertFalse(ParallelVerificationPipeline.isShadowJournalDocument(
                "projects/p1/databases/d1/documents/notes/about_ShadowJournal_backup"));
    }

    @Test
    public void testGetShardId_nestedSubcollectionsAndDatabaseNamedDocuments() {
        Document srcNested = Document.newBuilder()
                .setName("projects/p1/databases/documents/documents/orgs/o1/depts/d1/teams/t1/tasks/k1")
                .build();
        Document dstNested = Document.newBuilder()
                .setName("projects/p2/databases/dest-db/documents/orgs/o1/depts/d1/teams/t1/tasks/k1")
                .build();
        assertEquals(
                ParallelVerificationPipeline.getShardId(srcNested),
                ParallelVerificationPipeline.getShardId(dstNested));
    }

    @Test
    public void testReferenceValueNormalization_rewrittenIntraDbMatchesAndUnrewrittenMismatches() {
        String extRef = "projects/ext-p/databases/ext-db/documents/shared/doc1";
        Document srcDoc = Document.newBuilder()
                .setName("projects/src-p/databases/src-db/documents/orders/o1")
                .putFields("ref", Value.newBuilder().setReferenceValue("projects/src-p/databases/src-db/documents/users/u1").build())
                .putFields("ext", Value.newBuilder().setReferenceValue(extRef).build())
                .putFields("nested", Value.newBuilder().setMapValue(
                        MapValue.newBuilder()
                                .putFields("arr", Value.newBuilder().setArrayValue(
                                        ArrayValue.newBuilder()
                                                .addValues(Value.newBuilder().setReferenceValue("projects/src-p/databases/src-db/documents/orgs/a/items/b").build())
                                                .addValues(Value.newBuilder().setReferenceValue(extRef).build())
                                                .build()).build())
                                .build()).build())
                .build();

        Document dstRewritten = Document.newBuilder()
                .setName("projects/dst-p/databases/dst-db/documents/orders/o1")
                .putFields("ref", Value.newBuilder().setReferenceValue("projects/dst-p/databases/dst-db/documents/users/u1").build())
                .putFields("ext", Value.newBuilder().setReferenceValue(extRef).build())
                .putFields("nested", Value.newBuilder().setMapValue(
                        MapValue.newBuilder()
                                .putFields("arr", Value.newBuilder().setArrayValue(
                                        ArrayValue.newBuilder()
                                                .addValues(Value.newBuilder().setReferenceValue("projects/dst-p/databases/dst-db/documents/orgs/a/items/b").build())
                                                .addValues(Value.newBuilder().setReferenceValue(extRef).build())
                                                .build()).build())
                                .build()).build())
                .build();

        Document dstUnrewritten = Document.newBuilder()
                .setName("projects/dst-p/databases/dst-db/documents/orders/o1")
                .putFields("ref", Value.newBuilder().setReferenceValue("projects/src-p/databases/src-db/documents/users/u1").build())
                .putFields("ext", Value.newBuilder().setReferenceValue(extRef).build())
                .putFields("nested", srcDoc.getFieldsOrThrow("nested"))
                .build();

        Document dstAlteredExternal = dstRewritten.toBuilder()
                .putFields("ext", Value.newBuilder().setReferenceValue("projects/ext-p/databases/ext-db/documents/shared/doc2").build())
                .build();

        assertEquals(
                ParallelVerificationPipeline.hashContent(srcDoc),
                ParallelVerificationPipeline.hashContent(dstRewritten));
        assertEquals(
                ParallelVerificationPipeline.normalizeFieldsForComparison(srcDoc),
                ParallelVerificationPipeline.normalizeFieldsForComparison(dstRewritten));

        assertNotEquals(
                ParallelVerificationPipeline.hashContent(srcDoc),
                ParallelVerificationPipeline.hashContent(dstUnrewritten));
        assertNotEquals(
                ParallelVerificationPipeline.normalizeFieldsForComparison(srcDoc),
                ParallelVerificationPipeline.normalizeFieldsForComparison(dstUnrewritten));

        assertNotEquals(
                ParallelVerificationPipeline.hashContent(srcDoc),
                ParallelVerificationPipeline.hashContent(dstAlteredExternal));
    }

    @Test
    public void testBuildResumedRequest_setsExclusiveStartAfterAndPreservesEndAtAndReadTime() {
        Timestamp readTime = Timestamp.newBuilder().setSeconds(1700000123L).setNanos(456).build();
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", "load_test_data", readTime);
        Cursor c0 = Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue("projects/p1/databases/d1/documents/load_test_data/001")).build();
        Cursor c1 = Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue("projects/p1/databases/d1/documents/load_test_data/999")).build();
        RunQueryRequest base = ParallelVerificationPipeline.buildRunQueryRequests(partReq, Arrays.asList(c0, c1)).get(1);

        assertEquals(base, ParallelVerificationPipeline.buildResumedRequest(base, null));

        String lastDoc = "projects/p1/databases/d1/documents/load_test_data/500";
        RunQueryRequest resumed = ParallelVerificationPipeline.buildResumedRequest(base, lastDoc);
        assertEquals(base.getParent(), resumed.getParent());
        assertEquals(readTime, resumed.getReadTime());
        assertEquals(base.getStructuredQuery().getEndAt(), resumed.getStructuredQuery().getEndAt());
        assertFalse("Resumed startAt must be exclusive (before=false)", resumed.getStructuredQuery().getStartAt().getBefore());
        assertEquals(lastDoc, resumed.getStructuredQuery().getStartAt().getValues(0).getReferenceValue());
    }

    @Test
    public void testStreamPartitionWithRetries_resumesAfterTransientMidStreamErrorAndCancelsBrokenStream() {
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", null, null);
        RunQueryRequest base = ParallelVerificationPipeline.buildRunQueryRequests(partReq, Collections.emptyList()).get(0);

        Document doc1 = Document.newBuilder().setName("projects/p1/databases/d1/documents/c/1").build();
        Document shadow = Document.newBuilder().setName("projects/p1/databases/d1/documents/_ShadowJournal/s1").build();
        Document doc2 = Document.newBuilder().setName("projects/p1/databases/d1/documents/c/2").build();

        List<RunQueryRequest> seenRequests = new ArrayList<>();
        AtomicInteger cancelCount = new AtomicInteger();
        AtomicInteger attempt = new AtomicInteger();
        List<Document> emitted = new ArrayList<>();

        ParallelVerificationPipeline.streamPartitionWithRetries(
                base,
                true,
                req -> {
                    seenRequests.add(req);
                    int n = attempt.incrementAndGet();
                    return new ParallelVerificationPipeline.ResponseStream() {
                        @Override
                        public Iterator<RunQueryResponse> iterator() {
                            if (n == 1) {
                                List<RunQueryResponse> items = Arrays.asList(
                                        RunQueryResponse.newBuilder().setDocument(doc1).build(),
                                        RunQueryResponse.newBuilder().setDocument(shadow).build());
                                Iterator<RunQueryResponse> it = items.iterator();
                                return new Iterator<RunQueryResponse>() {
                                    @Override
                                    public boolean hasNext() {
                                        return true;
                                    }

                                    @Override
                                    public RunQueryResponse next() {
                                        if (it.hasNext()) {
                                            return it.next();
                                        }
                                        throw new StatusRuntimeException(Status.UNAVAILABLE.withDescription("deadline exceeded"));
                                    }
                                };
                            }
                            return Collections.singletonList(
                                    RunQueryResponse.newBuilder().setDocument(doc2).build()).iterator();
                        }

                        @Override
                        public void cancel() {
                            cancelCount.incrementAndGet();
                        }
                    };
                },
                emitted::add,
                ms -> {});

        assertEquals(2, seenRequests.size());
        assertFalse(seenRequests.get(0).getStructuredQuery().hasStartAt());
        assertEquals(shadow.getName(), seenRequests.get(1).getStructuredQuery().getStartAt().getValues(0).getReferenceValue());
        assertFalse(seenRequests.get(1).getStructuredQuery().getStartAt().getBefore());
        assertEquals(1, cancelCount.get());
        assertEquals(Arrays.asList(doc1, doc2), emitted);
    }

    @Test
    public void testStreamPartitionWithRetries_failsFastOnNonRetryableError() {
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", "c", null);
        RunQueryRequest base = ParallelVerificationPipeline.buildRunQueryRequests(partReq, Collections.emptyList()).get(0);
        AtomicInteger attempts = new AtomicInteger();
        try {
            ParallelVerificationPipeline.streamPartitionWithRetries(
                    base,
                    true,
                    req -> {
                        attempts.incrementAndGet();
                        throw new StatusRuntimeException(Status.PERMISSION_DENIED);
                    },
                    doc -> {},
                    ms -> {});
            throw new AssertionError("Expected StatusRuntimeException");
        } catch (StatusRuntimeException expected) {
            assertEquals(Status.Code.PERMISSION_DENIED, expected.getStatus().getCode());
            assertEquals(1, attempts.get());
        }
    }

    @Test
    public void testStreamPartitionWithRetries_exhaustsAfterMaxConsecutiveZeroProgressFailures() {
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", "c", null);
        RunQueryRequest base = ParallelVerificationPipeline.buildRunQueryRequests(partReq, Collections.emptyList()).get(0);
        AtomicInteger attempts = new AtomicInteger();
        try {
            ParallelVerificationPipeline.streamPartitionWithRetries(
                    base,
                    true,
                    req -> {
                        attempts.incrementAndGet();
                        throw new StatusRuntimeException(Status.DEADLINE_EXCEEDED);
                    },
                    doc -> {},
                    ms -> {});
            throw new AssertionError("Expected StatusRuntimeException");
        } catch (StatusRuntimeException expected) {
            assertEquals(Status.Code.DEADLINE_EXCEEDED, expected.getStatus().getCode());
            assertEquals(ParallelVerificationPipeline.MAX_CONSECUTIVE_STREAM_FAILURES + 1, attempts.get());
        }
    }

    @Test
    public void testBuildRunQueryRequests_sortsAndDeduplicatesMultiPageCursorsByFirestorePathOrder() {
        PartitionQueryRequest partReq =
                ParallelVerificationPipeline.buildPartitionQueryRequest("p1", "d1", null, null);
        // Simulate two interleaved/stratified PartitionQuery pages plus a duplicate cursor,
        // a hyphen-vs-slash path edge case (a/b < a-b/c despite '-' < '/'), and a nested child.
        String p1 = "projects/p1/databases/d1/documents/a/b";
        String p2 = "projects/p1/databases/d1/documents/a/b/sub/1";
        String p3 = "projects/p1/databases/d1/documents/a-b/c";
        String p4 = "projects/p1/databases/d1/documents/c/\uE000";
        String p5 = "projects/p1/databases/d1/documents/c/\uD83D\uDE00"; // U+1F600 (> U+E000 in UTF-8, < in UTF-16)

        List<Cursor> unsorted = Arrays.asList(
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p3)).build(),
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p5)).build(),
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p1)).build(),
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p3)).build(), // duplicate
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p4)).build(),
                Cursor.newBuilder().addValues(Value.newBuilder().setReferenceValue(p2)).build());

        List<RunQueryRequest> queries = ParallelVerificationPipeline.buildRunQueryRequests(partReq, unsorted);
        assertEquals(6, queries.size()); // 5 unique cursors -> 6 disjoint partitions
        List<String> expectedOrder = Arrays.asList(p1, p2, p3, p4, p5);
        for (int i = 0; i < expectedOrder.size(); i++) {
            assertEquals(expectedOrder.get(i), queries.get(i).getStructuredQuery().getEndAt().getValues(0).getReferenceValue());
            assertEquals(expectedOrder.get(i), queries.get(i + 1).getStructuredQuery().getStartAt().getValues(0).getReferenceValue());
        }
    }
}
