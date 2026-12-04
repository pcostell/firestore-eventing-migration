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

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.v1.Cursor;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RunQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import com.google.firestore.v1.StructuredQuery;
import com.google.firestore.v1.Value;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation.Required;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;

/**
 * Standard-to-Standard parallel verification pipeline comparing source and destination Firestore
 * databases across 100 hash shards and emitting a deterministically ordered diff report.
 *
 * <p>Uses GAPIC {@link FirestoreClient} directly inside {@link PartitionQueryDoFn} and {@link
 * RunQueryDoFn} so each RPC derives its own {@code x-goog-request-params} routing header from
 * {@code parent} (supporting two different projects/databases in one Beam job) and preserves {@code
 * read_time} on both {@code PartitionQuery} and every generated {@code RunQuery} partition.
 */
public class ParallelVerificationPipeline {
    private static final Logger LOG = Logger.getLogger(ParallelVerificationPipeline.class.getName());
    static final int NUM_SHARDS = 100;
    static final int MAX_SAMPLED_SHARDS = 100;
    static final int MAX_DIFF_LINES_IN_REPORT = 10_000;
    static final BigInteger MOD_2_256 = BigInteger.ONE.shiftLeft(256);
    static final String MISMATCH_METRIC_NAMESPACE = "verification";
    static final String MISMATCH_METRIC_NAME = "mismatching_shards";
    static final int MAX_CONSECUTIVE_STREAM_FAILURES = 10;
    static final int MAX_STREAM_RESUMPTIONS = 1_000;
    private static final long BASE_RETRY_DELAY_MS = 200L;
    private static final long MAX_RETRY_DELAY_MS = 10_000L;
    private static final long PROGRESS_RESUME_DELAY_MS = 100L;
    private static final String SELF_DB_REF_PREFIX = "__SELF_DB__/";

    public interface VerificationOptions extends PipelineOptions {
        @Description("Source Project ID")
        @Required
        String getSourceProject();
        void setSourceProject(String value);

        @Description("Source Database ID")
        @Required
        String getSourceDatabase();
        void setSourceDatabase(String value);

        @Description("Destination Project ID")
        @Required
        String getDestProject();
        void setDestProject(String value);

        @Description("Destination Database ID")
        @Required
        String getDestDatabase();
        void setDestDatabase(String value);

        @Description("Collection Name to verify (leave empty or '*' for full database including all nested subcollections)")
        String getCollectionName();
        void setCollectionName(String value);

        @Description("Output Report Path (use gs://... for Dataflow)")
        @Default.String("detailed-diff-report.txt")
        String getReportPath();
        void setReportPath(String value);

        @Description("Read Timestamp (ISO-8601 format, e.g., 2026-05-08T00:00:00Z)")
        String getReadTimestamp();
        void setReadTimestamp(String value);
    }

    public static void main(String[] args) {
        VerificationOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().as(VerificationOptions.class);
        String collection = options.getCollectionName();

        com.google.protobuf.Timestamp readTime = null;
        if (options.getReadTimestamp() != null && !options.getReadTimestamp().isEmpty()) {
            Instant instant = Instant.parse(options.getReadTimestamp());
            readTime = com.google.protobuf.Timestamp.newBuilder()
                    .setSeconds(instant.getEpochSecond())
                    .setNanos(instant.getNano())
                    .build();
        }

        Pipeline p = Pipeline.create(options);

        PCollection<Document> srcDocsRaw = readFirestore(
                p, options.getSourceProject(), options.getSourceDatabase(), collection, "Read Source DB", readTime);
        PCollection<Document> dstDocsRaw = readFirestore(
                p, options.getDestProject(), options.getDestDatabase(), collection, "Read Dest DB", readTime);

        PCollection<String> reportLines = buildVerificationReport(p, srcDocsRaw, dstDocsRaw);
        reportLines.apply("Write Detailed Report", TextIO.write().to(options.getReportPath()).withoutSharding());

        PipelineResult result = p.run();
        PipelineResult.State finalState = result.waitUntilFinish();
        if (finalState != PipelineResult.State.DONE) {
            throw new RuntimeException("Verification pipeline did not finish cleanly: " + finalState);
        }

        long mismatchingShards = extractMismatchCount(result);
        if (mismatchingShards > 0) {
            throw new RuntimeException(
                    "Verification failed: " + mismatchingShards + " mismatching shard(s) detected. See report at: " + options.getReportPath());
        }
        LOG.info("Verification succeeded with 0 mismatching shards.");
    }

    private static long extractMismatchCount(PipelineResult result) {
        MetricQueryResults metrics = result.metrics().queryMetrics(
                MetricsFilter.builder()
                        .addNameFilter(MetricNameFilter.named(MISMATCH_METRIC_NAMESPACE, MISMATCH_METRIC_NAME))
                        .build());
        long total = 0;
        for (MetricResult<Long> counter : metrics.getCounters()) {
            Long committed = counter.getCommitted() != null ? counter.getCommitted() : counter.getAttempted();
            if (committed != null) {
                total += committed;
            }
        }
        return total;
    }

    static PCollection<String> buildVerificationReport(
            Pipeline p, PCollection<Document> srcDocsRaw, PCollection<Document> dstDocsRaw) {
        PCollection<KV<Integer, ShardMetrics>> srcShards = srcDocsRaw
                .apply("Extract Source Shard Hash", ParDo.of(new ShardHashFn()))
                .apply("Sum Source Shards", Combine.perKey(new ShardMetricsCombineFn()));

        PCollection<KV<Integer, ShardMetrics>> dstShards = dstDocsRaw
                .apply("Extract Dest Shard Hash", ParDo.of(new ShardHashFn()))
                .apply("Sum Dest Shards", Combine.perKey(new ShardMetricsCombineFn()));

        final TupleTag<ShardMetrics> srcTag = new TupleTag<>();
        final TupleTag<ShardMetrics> dstTag = new TupleTag<>();

        PCollection<KV<Integer, CoGbkResult>> joinedShards = KeyedPCollectionTuple
                .of(srcTag, srcShards)
                .and(dstTag, dstShards)
                .apply("Join Shards Checksum", CoGroupByKey.create());

        PCollection<KV<Integer, String>> shardBreakdown = joinedShards.apply(
                "Format Shard Metrics Lines",
                ParDo.of(new DoFn<KV<Integer, CoGbkResult>, KV<Integer, String>>() {
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        int shardId = c.element().getKey();
                        CoGbkResult result = c.element().getValue();

                        ShardMetrics srcMetric = result.getOnly(srcTag, null);
                        ShardMetrics dstMetric = result.getOnly(dstTag, null);

                        long srcCount = (srcMetric != null) ? srcMetric.count : 0;
                        long dstCount = (dstMetric != null) ? dstMetric.count : 0;
                        String srcHash = (srcMetric != null) ? srcMetric.hash : "0";
                        String dstHash = (dstMetric != null) ? dstMetric.hash : "0";
                        boolean mismatch = srcCount != dstCount || !Objects.equals(srcHash, dstHash);

                        c.output(KV.of(
                                shardId,
                                String.format("  - Shard %02d: SrcCount=%-8d DstCount=%-8d Mismatch=%b", shardId, srcCount, dstCount, mismatch)));
                    }
                }));

        PCollection<Integer> mismatchingShards = joinedShards.apply(
                "Compare Shard Checksums",
                ParDo.of(new DoFn<KV<Integer, CoGbkResult>, Integer>() {
                    private final Counter mismatchCounter = Metrics.counter(MISMATCH_METRIC_NAMESPACE, MISMATCH_METRIC_NAME);

                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        int shardId = c.element().getKey();
                        CoGbkResult result = c.element().getValue();

                        ShardMetrics srcMetric = result.getOnly(srcTag, null);
                        ShardMetrics dstMetric = result.getOnly(dstTag, null);

                        long srcCount = (srcMetric != null) ? srcMetric.count : 0;
                        long dstCount = (dstMetric != null) ? dstMetric.count : 0;
                        String srcHash = (srcMetric != null) ? srcMetric.hash : "0";
                        String dstHash = (dstMetric != null) ? dstMetric.hash : "0";

                        if (srcCount != dstCount || !Objects.equals(srcHash, dstHash)) {
                            mismatchCounter.inc();
                            c.output(shardId);
                        }
                    }
                }));

        PCollectionView<Long> totalSrcCountView = srcShards
                .apply("Extract Source Counts", ParDo.of(new DoFn<KV<Integer, ShardMetrics>, Long>() {
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        c.output(c.element().getValue().count);
                    }
                }))
                .apply("Sum Total Source Counts", Combine.globally(Sum.ofLongs()))
                .apply("Create Src View", View.asSingleton());

        PCollectionView<Long> totalDstCountView = dstShards
                .apply("Extract Dest Counts", ParDo.of(new DoFn<KV<Integer, ShardMetrics>, Long>() {
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        c.output(c.element().getValue().count);
                    }
                }))
                .apply("Sum Total Dest Counts", Combine.globally(Sum.ofLongs()))
                .apply("Create Dst View", View.asSingleton());

        PCollectionView<Long> mismatchCountView = mismatchingShards
                .apply("Count Mismatches", Count.globally())
                .apply("Create Mismatch View", View.asSingleton());

        PCollectionView<Iterable<Integer>> targetShardsView = mismatchingShards
                .apply("Sample Mismatching Shards", Sample.fixedSizeGlobally(MAX_SAMPLED_SHARDS))
                .apply("Create Target Shards View", View.asSingleton());

        PCollection<Document> filteredSrcDocs = srcDocsRaw.apply(
                "Filter Src Docs By Mismatch Shards",
                ParDo.of(new FilterByShardsFn(targetShardsView)).withSideInputs(targetShardsView));

        PCollection<Document> filteredDstDocs = dstDocsRaw.apply(
                "Filter Dst Docs By Mismatch Shards",
                ParDo.of(new FilterByShardsFn(targetShardsView)).withSideInputs(targetShardsView));

        PCollection<String> diffResults = runDetailedDiff(filteredSrcDocs, filteredDstDocs);

        PCollectionView<List<KV<Integer, String>>> shardBreakdownView = shardBreakdown
                .apply("Collect Shard Breakdown", View.asList());
        PCollectionView<List<String>> diffSamplesView = diffResults
                .apply("Sample Diff Lines", Sample.any(MAX_DIFF_LINES_IN_REPORT))
                .apply("Collect Diff Samples", View.asList());

        return p.apply("Create Report Trigger", Create.of(1L))
                .apply("Render Ordered Report", ParDo.of(new DoFn<Long, String>() {
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        long srcTotal = c.sideInput(totalSrcCountView);
                        long dstTotal = c.sideInput(totalDstCountView);
                        long mismatches = c.sideInput(mismatchCountView);

                        c.output("==================================================================");
                        c.output("            MIGRATION LOAD TEST VERIFICATION REPORT               ");
                        c.output("==================================================================");
                        c.output(String.format("* Total Source Documents Examined      : %,d", srcTotal));
                        c.output(String.format("* Total Destination Documents Examined : %,d", dstTotal));
                        c.output(String.format("* Total Mismatching Shards             : %,d", mismatches));
                        c.output("==================================================================");
                        c.output("");
                        c.output("------------------------------------------------------------------");
                        c.output("                    COMPLETE SHARDED MANIFEST BREAKDOWN           ");
                        c.output("------------------------------------------------------------------");

                        List<KV<Integer, String>> sortedShards = new ArrayList<>(c.sideInput(shardBreakdownView));
                        sortedShards.sort(Comparator.comparingInt(KV::getKey));
                        for (KV<Integer, String> entry : sortedShards) {
                            c.output(entry.getValue());
                        }

                        c.output("------------------------------------------------------------------");
                        c.output("");

                        if (mismatches > 0) {
                            c.output("==================================================================");
                            c.output("              DETAILED MISMATCHING DOCUMENT SAMPLES               ");
                            c.output("==================================================================");
                            List<String> sortedDiffs = new ArrayList<>(c.sideInput(diffSamplesView));
                            Collections.sort(sortedDiffs);
                            for (String diff : sortedDiffs) {
                                c.output(diff);
                            }
                            if (sortedDiffs.size() >= MAX_DIFF_LINES_IN_REPORT) {
                                c.output(String.format("WARNING: Diff output capped at %,d lines.", MAX_DIFF_LINES_IN_REPORT));
                            }
                        }
                    }
                }).withSideInputs(
                        totalSrcCountView,
                        totalDstCountView,
                        mismatchCountView,
                        shardBreakdownView,
                        diffSamplesView));
    }

    static PartitionQueryRequest buildPartitionQueryRequest(
            String project, String dbId, String collection, com.google.protobuf.Timestamp readTime) {
        String parent = String.format("projects/%s/databases/%s/documents", project, dbId);

        StructuredQuery.CollectionSelector.Builder selectorBuilder =
                StructuredQuery.CollectionSelector.newBuilder()
                        .setAllDescendants(true);
        if (collection != null && !collection.trim().isEmpty() && !"*".equals(collection.trim())) {
            selectorBuilder.setCollectionId(collection.trim());
        }

        StructuredQuery query = StructuredQuery.newBuilder()
                .addFrom(selectorBuilder.build())
                .addOrderBy(
                        StructuredQuery.Order.newBuilder()
                                .setField(StructuredQuery.FieldReference.newBuilder().setFieldPath("__name__").build())
                                .setDirection(StructuredQuery.Direction.ASCENDING)
                                .build())
                .build();

        PartitionQueryRequest.Builder requestBuilder = PartitionQueryRequest.newBuilder()
                .setParent(parent)
                .setStructuredQuery(query)
                .setPartitionCount(5000);

        if (readTime != null) {
            requestBuilder.setReadTime(readTime);
        }

        return requestBuilder.build();
    }

    /**
     * Compares Firestore {@code __name__} resource paths using Firestore's canonical order:
     * {@code /}-separated path segments compared lexicographically by unsigned UTF-8 bytes
     * (so {@code a/b < a-b/c} and supplementary code points sort after BMP private-use chars).
     */
    static int compareResourcePaths(String pathA, String pathB) {
        if (Objects.equals(pathA, pathB)) {
            return 0;
        }
        String[] segsA = pathA.split("/", -1);
        String[] segsB = pathB.split("/", -1);
        int minLen = Math.min(segsA.length, segsB.length);
        for (int i = 0; i < minLen; i++) {
            if (!segsA[i].equals(segsB[i])) {
                byte[] bytesA = segsA[i].getBytes(StandardCharsets.UTF_8);
                byte[] bytesB = segsB[i].getBytes(StandardCharsets.UTF_8);
                int cmp = compareUnsignedBytes(bytesA, bytesB);
                if (cmp != 0) {
                    return cmp;
                }
            }
        }
        return Integer.compare(segsA.length, segsB.length);
    }

    private static int compareUnsignedBytes(byte[] a, byte[] b) {
        int min = Math.min(a.length, b.length);
        for (int i = 0; i < min; i++) {
            int ua = a[i] & 0xFF;
            int ub = b[i] & 0xFF;
            if (ua != ub) {
                return Integer.compare(ua, ub);
            }
        }
        return Integer.compare(a.length, b.length);
    }

    private static String extractReferenceValue(Cursor cursor) {
        for (Value v : cursor.getValuesList()) {
            if (!v.getReferenceValue().isEmpty()) {
                return v.getReferenceValue();
            }
        }
        return "";
    }

    static final Comparator<Cursor> CURSOR_REFERENCE_VALUE_COMPARATOR =
            (c1, c2) -> compareResourcePaths(extractReferenceValue(c1), extractReferenceValue(c2));

    /**
     * Converts a {@link PartitionQueryRequest} and the returned split {@link Cursor}s into disjoint,
     * bounded {@link RunQueryRequest}s, preserving {@code read_time} on every partition query.
     *
     * <p>Firestore {@code PartitionQuery} only guarantees cursor order within a single response page;
     * multi-page responses return separate stratified pages spanning the full keyspace. Cursors MUST
     * be sorted globally across all pages by Firestore resource-path order and deduplicated before
     * constructing adjacent {@code [c_{i-1}, c_i)} intervals, otherwise every page re-scans the DB.
     */
    static List<RunQueryRequest> buildRunQueryRequests(
            PartitionQueryRequest partitionRequest, List<Cursor> cursors) {
        List<RunQueryRequest> results = new ArrayList<>();
        StructuredQuery baseQuery = partitionRequest.getStructuredQuery();
        String parent = partitionRequest.getParent();
        boolean hasReadTime = partitionRequest.hasReadTime();
        com.google.protobuf.Timestamp readTime = partitionRequest.getReadTime();

        List<Cursor> sortedCursors = new ArrayList<>();
        if (cursors != null && !cursors.isEmpty()) {
            List<Cursor> copy = new ArrayList<>(cursors);
            copy.sort(CURSOR_REFERENCE_VALUE_COMPARATOR);
            String prevRef = null;
            for (Cursor cursor : copy) {
                String ref = extractReferenceValue(cursor);
                if (prevRef == null || !ref.equals(prevRef)) {
                    sortedCursors.add(cursor);
                    prevRef = ref;
                }
            }
        }

        if (sortedCursors.isEmpty()) {
            RunQueryRequest.Builder req = RunQueryRequest.newBuilder()
                    .setParent(parent)
                    .setStructuredQuery(baseQuery);
            if (hasReadTime) {
                req.setReadTime(readTime);
            }
            results.add(req.build());
            return results;
        }

        for (int i = 0; i <= sortedCursors.size(); i++) {
            StructuredQuery.Builder qBuilder = baseQuery.toBuilder();
            if (i > 0) {
                qBuilder.setStartAt(sortedCursors.get(i - 1).toBuilder().setBefore(true).build());
            }
            if (i < sortedCursors.size()) {
                qBuilder.setEndAt(sortedCursors.get(i).toBuilder().setBefore(true).build());
            }
            RunQueryRequest.Builder req = RunQueryRequest.newBuilder()
                    .setParent(parent)
                    .setStructuredQuery(qBuilder.build());
            if (hasReadTime) {
                req.setReadTime(readTime);
            }
            results.add(req.build());
        }
        return results;
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    interface ResponseStream extends Iterable<RunQueryResponse> {
        void cancel();
    }

    static RunQueryRequest buildResumedRequest(RunQueryRequest baseReq, String lastDocName) {
        if (lastDocName == null) {
            return baseReq;
        }
        Cursor startAfter = Cursor.newBuilder()
                .addValues(Value.newBuilder().setReferenceValue(lastDocName).build())
                .setBefore(false)
                .build();
        return baseReq.toBuilder()
                .setStructuredQuery(baseReq.getStructuredQuery().toBuilder().setStartAt(startAfter).build())
                .build();
    }

    static boolean isRetryableStreamException(Throwable error) {
        Throwable cur = error;
        int depth = 0;
        while (cur != null && depth++ < 20) {
            if (cur instanceof InterruptedException) {
                return false;
            }
            if (cur instanceof ApiException) {
                StatusCode.Code code = ((ApiException) cur).getStatusCode().getCode();
                switch (code) {
                    case UNAVAILABLE:
                    case DEADLINE_EXCEEDED:
                    case RESOURCE_EXHAUSTED:
                    case INTERNAL:
                    case ABORTED:
                    case UNKNOWN:
                    case CANCELLED:
                        return true;
                    default:
                        return false;
                }
            }
            if (cur instanceof StatusRuntimeException) {
                Status.Code code = ((StatusRuntimeException) cur).getStatus().getCode();
                switch (code) {
                    case UNAVAILABLE:
                    case DEADLINE_EXCEEDED:
                    case RESOURCE_EXHAUSTED:
                    case INTERNAL:
                    case ABORTED:
                    case UNKNOWN:
                    case CANCELLED:
                        return true;
                    default:
                        return false;
                }
            }
            if (cur instanceof IOException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static long computeEqualJitterBackoffMs(int consecutiveFailure) {
        int shift = Math.min(consecutiveFailure - 1, 16);
        long exp = Math.min(MAX_RETRY_DELAY_MS, BASE_RETRY_DELAY_MS << shift);
        long half = Math.max(1L, exp / 2L);
        return half + ThreadLocalRandom.current().nextLong(half + 1L);
    }

    static void streamPartitionWithRetries(
            RunQueryRequest baseReq,
            boolean excludeShadowJournal,
            Function<RunQueryRequest, ResponseStream> streamOpener,
            Consumer<Document> output,
            Sleeper sleeper) {
        String lastDocName = null;
        int consecutiveFailures = 0;
        int resumptions = 0;

        while (true) {
            RunQueryRequest attemptReq = buildResumedRequest(baseReq, lastDocName);
            String beforeDocName = lastDocName;
            ResponseStream stream = null;
            boolean completed = false;
            try {
                stream = streamOpener.apply(attemptReq);
                for (RunQueryResponse resp : stream) {
                    if (resp.hasDocument()) {
                        Document doc = resp.getDocument();
                        if (!excludeShadowJournal || !isShadowJournalDocument(doc.getName())) {
                            output.accept(doc);
                        }
                        lastDocName = doc.getName();
                    }
                }
                completed = true;
                return;
            } catch (RuntimeException e) {
                if (!isRetryableStreamException(e)) {
                    throw e;
                }
                boolean madeProgress = !Objects.equals(beforeDocName, lastDocName);
                resumptions++;
                long delayMs;
                if (madeProgress) {
                    consecutiveFailures = 0;
                    delayMs = PROGRESS_RESUME_DELAY_MS;
                } else {
                    consecutiveFailures++;
                    delayMs = computeEqualJitterBackoffMs(consecutiveFailures);
                }
                if (consecutiveFailures > MAX_CONSECUTIVE_STREAM_FAILURES || resumptions > MAX_STREAM_RESUMPTIONS) {
                    throw e;
                }
                LOG.log(
                        Level.WARNING,
                        String.format(
                                "Retrying RunQuery partition for %s (resumption=%d, consecutiveFailures=%d, madeProgress=%b, delayMs=%d): %s",
                                baseReq.getParent(), resumptions, consecutiveFailures, madeProgress, delayMs, e.getMessage()));
                try {
                    sleeper.sleep(delayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while backing off RunQuery retry", ie);
                }
            } finally {
                if (!completed && stream != null) {
                    stream.cancel();
                }
            }
        }
    }

    static class PartitionQueryDoFn extends DoFn<PartitionQueryRequest, RunQueryRequest> {
        private transient FirestoreClient client;

        @Setup
        public void setup() throws IOException {
            this.client = FirestoreClient.create();
        }

        @Teardown
        public void teardown() {
            if (client != null) {
                client.close();
            }
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            PartitionQueryRequest req = c.element();
            List<Cursor> cursors = fetchCursorsWithRetries(req);
            for (RunQueryRequest runReq : buildRunQueryRequests(req, cursors)) {
                c.output(runReq);
            }
        }

        private List<Cursor> fetchCursorsWithRetries(PartitionQueryRequest req) {
            int failure = 0;
            while (true) {
                try {
                    List<Cursor> cursors = new ArrayList<>();
                    for (Cursor cursor : client.partitionQuery(req).iterateAll()) {
                        cursors.add(cursor);
                    }
                    return cursors;
                } catch (RuntimeException e) {
                    failure++;
                    if (!isRetryableStreamException(e) || failure > MAX_CONSECUTIVE_STREAM_FAILURES) {
                        throw e;
                    }
                    long delayMs = computeEqualJitterBackoffMs(failure);
                    LOG.log(
                            Level.WARNING,
                            String.format(
                                    "Retrying PartitionQuery for %s (attempt=%d, delayMs=%d): %s",
                                    req.getParent(), failure, delayMs, e.getMessage()));
                    try {
                        Thread.sleep(delayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted while backing off PartitionQuery retry", ie);
                    }
                }
            }
        }
    }

    static class RunQueryDoFn extends DoFn<RunQueryRequest, Document> {
        private final boolean excludeShadowJournal;
        private transient FirestoreClient client;

        RunQueryDoFn(boolean excludeShadowJournal) {
            this.excludeShadowJournal = excludeShadowJournal;
        }

        @Setup
        public void setup() throws IOException {
            this.client = FirestoreClient.create();
        }

        @Teardown
        public void teardown() {
            if (client != null) {
                client.close();
            }
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            RunQueryRequest req = c.element();
            streamPartitionWithRetries(
                    req,
                    excludeShadowJournal,
                    attemptReq -> {
                        ServerStream<RunQueryResponse> serverStream = client.runQueryCallable().call(attemptReq);
                        return new ResponseStream() {
                            @Override
                            public java.util.Iterator<RunQueryResponse> iterator() {
                                return serverStream.iterator();
                            }

                            @Override
                            public void cancel() {
                                serverStream.cancel();
                            }
                        };
                    },
                    c::output,
                    Thread::sleep);
        }
    }

    @SuppressWarnings("deprecation")
    private static PCollection<Document> readFirestore(
            Pipeline p,
            String project,
            String dbId,
            String collection,
            String stepName,
            com.google.protobuf.Timestamp readTime) {
        PartitionQueryRequest request = buildPartitionQueryRequest(project, dbId, collection, readTime);
        boolean excludeShadowJournal = !"_ShadowJournal".equals(collection);

        // Reshuffle breaks Dataflow fusion between PartitionQueryDoFn and RunQueryDoFn so
        // partition scans fan out across all workers instead of serializing on a single worker.
        return p.apply("Create Request " + stepName, Create.of(request))
                .apply("Partition " + stepName, ParDo.of(new PartitionQueryDoFn()))
                .apply("Reshuffle " + stepName, Reshuffle.viaRandomKey())
                .apply("Run " + stepName, ParDo.of(new RunQueryDoFn(excludeShadowJournal)));
    }

    private static int findRelativeDocumentPathStart(String path) {
        if (path == null || !path.startsWith("projects/")) {
            throw new IllegalArgumentException("Invalid document path: " + path);
        }
        int slashAfterProject = path.indexOf('/', "projects/".length());
        if (slashAfterProject < 0 || !path.startsWith("/databases/", slashAfterProject)) {
            throw new IllegalArgumentException("Invalid document path: " + path);
        }
        int dbStart = slashAfterProject + "/databases/".length();
        int slashAfterDb = path.indexOf('/', dbStart);
        if (slashAfterDb < 0 || !path.startsWith("/documents/", slashAfterDb)) {
            throw new IllegalArgumentException("Invalid document path: " + path);
        }
        return slashAfterDb + "/documents/".length();
    }

    static String extractRelativeDocumentPath(String path) {
        return path.substring(findRelativeDocumentPathStart(path));
    }

    static String extractDocumentsPrefixOrNull(String path) {
        if (path == null || path.isEmpty()) {
            return null;
        }
        try {
            return path.substring(0, findRelativeDocumentPathStart(path));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    static boolean isShadowJournalDocument(String docName) {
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

    static String normalizeReferenceValue(String ref, String ownDocsPrefix) {
        if (ownDocsPrefix != null && ref.startsWith(ownDocsPrefix)) {
            return SELF_DB_REF_PREFIX + ref.substring(ownDocsPrefix.length());
        }
        return ref;
    }

    static Value normalizeValueForComparison(Value value, String ownDocsPrefix) {
        if (ownDocsPrefix == null) {
            return value;
        }
        switch (value.getValueTypeCase()) {
            case REFERENCE_VALUE: {
                String ref = value.getReferenceValue();
                if (ref.startsWith(ownDocsPrefix)) {
                    return Value.newBuilder()
                            .setReferenceValue(SELF_DB_REF_PREFIX + ref.substring(ownDocsPrefix.length()))
                            .build();
                }
                return value;
            }
            case MAP_VALUE: {
                com.google.firestore.v1.MapValue mapValue = value.getMapValue();
                com.google.firestore.v1.MapValue.Builder mapBuilder = null;
                for (Map.Entry<String, Value> entry : mapValue.getFieldsMap().entrySet()) {
                    Value original = entry.getValue();
                    Value normalized = normalizeValueForComparison(original, ownDocsPrefix);
                    if (normalized != original) {
                        if (mapBuilder == null) {
                            mapBuilder = mapValue.toBuilder();
                        }
                        mapBuilder.putFields(entry.getKey(), normalized);
                    }
                }
                return mapBuilder == null
                        ? value
                        : Value.newBuilder().setMapValue(mapBuilder.build()).build();
            }
            case ARRAY_VALUE: {
                com.google.firestore.v1.ArrayValue arrayValue = value.getArrayValue();
                com.google.firestore.v1.ArrayValue.Builder arrayBuilder = null;
                for (int i = 0; i < arrayValue.getValuesCount(); i++) {
                    Value original = arrayValue.getValues(i);
                    Value normalized = normalizeValueForComparison(original, ownDocsPrefix);
                    if (normalized != original) {
                        if (arrayBuilder == null) {
                            arrayBuilder = arrayValue.toBuilder();
                        }
                        arrayBuilder.setValues(i, normalized);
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

    static Map<String, Value> normalizeFieldsForComparison(Document doc) {
        String ownDocsPrefix = extractDocumentsPrefixOrNull(doc.getName());
        if (ownDocsPrefix == null) {
            return doc.getFieldsMap();
        }
        Map<String, Value> normalized = new HashMap<>();
        for (Map.Entry<String, Value> entry : doc.getFieldsMap().entrySet()) {
            normalized.put(entry.getKey(), normalizeValueForComparison(entry.getValue(), ownDocsPrefix));
        }
        return normalized;
    }

    static int getShardId(Document doc) {
        String relativePath = extractRelativeDocumentPath(doc.getName());
        return Math.floorMod(relativePath.hashCode(), NUM_SHARDS);
    }

    private static void updateInt(MessageDigest md, int value) {
        md.update(ByteBuffer.allocate(4).putInt(value).array());
    }

    private static void updateLong(MessageDigest md, long value) {
        md.update(ByteBuffer.allocate(8).putLong(value).array());
    }

    private static void updateLengthPrefixedBytes(MessageDigest md, byte[] bytes) {
        updateInt(md, bytes.length);
        md.update(bytes);
    }

    private static void updateLengthPrefixedString(MessageDigest md, String str) {
        updateLengthPrefixedBytes(md, str.getBytes(StandardCharsets.UTF_8));
    }

    public static void hashLogicalValue(MessageDigest md, Value value) {
        hashLogicalValue(md, value, null);
    }

    static void hashLogicalValue(MessageDigest md, Value value, String ownDocsPrefix) {
        switch (value.getValueTypeCase()) {
            case STRING_VALUE:
                md.update((byte) 1);
                updateLengthPrefixedString(md, value.getStringValue());
                break;
            case INTEGER_VALUE:
                md.update((byte) 2);
                updateLong(md, value.getIntegerValue());
                break;
            case DOUBLE_VALUE:
                md.update((byte) 3);
                updateLong(md, Double.doubleToLongBits(value.getDoubleValue()));
                break;
            case BOOLEAN_VALUE:
                md.update((byte) 4);
                md.update((byte) (value.getBooleanValue() ? 1 : 0));
                break;
            case TIMESTAMP_VALUE:
                md.update((byte) 5);
                updateLong(md, value.getTimestampValue().getSeconds());
                updateInt(md, value.getTimestampValue().getNanos());
                break;
            case NULL_VALUE:
                md.update((byte) 6);
                break;
            case REFERENCE_VALUE:
                md.update((byte) 7);
                updateLengthPrefixedString(md, normalizeReferenceValue(value.getReferenceValue(), ownDocsPrefix));
                break;
            case GEO_POINT_VALUE:
                md.update((byte) 8);
                updateLong(md, Double.doubleToLongBits(value.getGeoPointValue().getLatitude()));
                updateLong(md, Double.doubleToLongBits(value.getGeoPointValue().getLongitude()));
                break;
            case ARRAY_VALUE:
                md.update((byte) 9);
                List<Value> values = value.getArrayValue().getValuesList();
                updateInt(md, values.size());
                for (Value v : values) {
                    hashLogicalValue(md, v, ownDocsPrefix);
                }
                break;
            case MAP_VALUE:
                md.update((byte) 10);
                TreeMap<String, Value> sortedMap = new TreeMap<>(value.getMapValue().getFieldsMap());
                updateInt(md, sortedMap.size());
                for (Map.Entry<String, Value> entry : sortedMap.entrySet()) {
                    updateLengthPrefixedString(md, entry.getKey());
                    hashLogicalValue(md, entry.getValue(), ownDocsPrefix);
                }
                break;
            case BYTES_VALUE:
                md.update((byte) 11);
                updateLengthPrefixedBytes(md, value.getBytesValue().toByteArray());
                break;
            case VALUETYPE_NOT_SET:
                md.update((byte) 0);
                break;
        }
    }

    public static BigInteger hashContent(Document doc) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            String ownDocsPrefix = extractDocumentsPrefixOrNull(doc.getName());
            if (ownDocsPrefix != null) {
                updateLengthPrefixedString(md, extractRelativeDocumentPath(doc.getName()));
            } else {
                updateLengthPrefixedString(md, doc.getName());
            }

            TreeMap<String, Value> sortedFields = new TreeMap<>(doc.getFieldsMap());
            updateInt(md, sortedFields.size());
            for (Map.Entry<String, Value> entry : sortedFields.entrySet()) {
                updateLengthPrefixedString(md, entry.getKey());
                hashLogicalValue(md, entry.getValue(), ownDocsPrefix);
            }

            return new BigInteger(1, md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    private static class ShardHashFn extends DoFn<Document, KV<Integer, KV<Long, BigInteger>>> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            Document doc = c.element();
            int shardId = getShardId(doc);
            BigInteger hash = hashContent(doc);
            c.output(KV.of(shardId, KV.of(1L, hash)));
        }
    }

    public static class DocInfo implements Serializable {
        public String hash;
        public Document doc;

        public DocInfo(String hash, Document doc) {
            this.hash = hash;
            this.doc = doc;
        }
    }

    private static class MapDocInfoFn extends DoFn<Document, KV<String, DocInfo>> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            Document doc = c.element();
            String relativePath = extractRelativeDocumentPath(doc.getName());
            String hash = hashContent(doc).toString(16);
            c.output(KV.of(relativePath, new DocInfo(hash, doc)));
        }
    }

    private static class FilterByShardsFn extends DoFn<Document, Document> {
        private final PCollectionView<Iterable<Integer>> targetShardsView;

        public FilterByShardsFn(PCollectionView<Iterable<Integer>> targetShardsView) {
            this.targetShardsView = targetShardsView;
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            Document doc = c.element();
            Iterable<Integer> targetShards = c.sideInput(targetShardsView);
            if (targetShards == null) {
                return;
            }
            int shardId = getShardId(doc);
            for (int s : targetShards) {
                if (s == shardId) {
                    c.output(doc);
                    return;
                }
            }
        }
    }

    private static PCollection<String> runDetailedDiff(PCollection<Document> srcDocs, PCollection<Document> dstDocs) {
        PCollection<KV<String, DocInfo>> srcMapped = srcDocs.apply("Map Src Doc Info", ParDo.of(new MapDocInfoFn()));
        PCollection<KV<String, DocInfo>> dstMapped = dstDocs.apply("Map Dst Doc Info", ParDo.of(new MapDocInfoFn()));

        final TupleTag<DocInfo> srcTag = new TupleTag<>();
        final TupleTag<DocInfo> dstTag = new TupleTag<>();

        PCollection<KV<String, CoGbkResult>> joined = KeyedPCollectionTuple
                .of(srcTag, srcMapped)
                .and(dstTag, dstMapped)
                .apply("Join Filtered Docs", CoGroupByKey.create());

        return joined.apply("Diff Filtered Docs", ParDo.of(new DoFn<KV<String, CoGbkResult>, String>() {
            @ProcessElement
            public void processElement(ProcessContext c) {
                String path = c.element().getKey();
                CoGbkResult result = c.element().getValue();

                DocInfo src = result.getOnly(srcTag, null);
                DocInfo dst = result.getOnly(dstTag, null);

                if (src == null && dst != null) {
                    c.output("EXTRA: " + path + " | DestHash=" + dst.hash);
                } else if (src != null && dst == null) {
                    c.output("MISSING: " + path + " | SrcHash=" + src.hash);
                } else if (src != null && dst != null) {
                    if (!normalizeFieldsForComparison(src.doc).equals(normalizeFieldsForComparison(dst.doc))) {
                        c.output("MISMATCH: " + path + " | Fields differ");
                    }
                }
            }
        }));
    }

    public static class ShardMetrics implements Serializable {
        public long count;
        public String hash;

        public ShardMetrics(long count, String hash) {
            this.count = count;
            this.hash = hash;
        }
    }

    static class ShardMetricsCombineFn extends Combine.CombineFn<KV<Long, BigInteger>, ShardMetricsAccum, ShardMetrics> {
        @Override
        public ShardMetricsAccum createAccumulator() {
            return new ShardMetricsAccum();
        }

        @Override
        public ShardMetricsAccum addInput(ShardMetricsAccum accum, KV<Long, BigInteger> input) {
            accum.count += input.getKey();
            accum.hash = accum.hash.add(input.getValue()).mod(MOD_2_256);
            return accum;
        }

        @Override
        public ShardMetricsAccum mergeAccumulators(Iterable<ShardMetricsAccum> accums) {
            ShardMetricsAccum merged = new ShardMetricsAccum();
            for (ShardMetricsAccum accum : accums) {
                merged.count += accum.count;
                merged.hash = merged.hash.add(accum.hash).mod(MOD_2_256);
            }
            return merged;
        }

        @Override
        public ShardMetrics extractOutput(ShardMetricsAccum accum) {
            return new ShardMetrics(accum.count, accum.hash.toString(16));
        }
    }

    public static class ShardMetricsAccum implements Serializable {
        public long count = 0;
        public BigInteger hash = BigInteger.ZERO;
    }
}
