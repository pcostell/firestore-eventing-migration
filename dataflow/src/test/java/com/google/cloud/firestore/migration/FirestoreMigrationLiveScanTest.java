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

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.cloud.firestore.v1.FirestoreSettings;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RunQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import io.grpc.ManagedChannelBuilder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.firestore.FirestoreIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Assume;
import org.junit.Test;

/**
 * Live / Emulator end-to-end verification test for full-database kindless {@code PartitionQuery}
 * and {@code RunQuery} via Apache Beam {@link FirestoreIO} and {@link FirestoreSink}.
 *
 * <p>Skipped automatically during unit test runs unless either:
 *
 * <ul>
 *   <li>{@code FIRESTORE_EMULATOR_HOST} is set (runs against local Cloud Firestore Emulator), or
 *   <li>{@code LIVE_FIRESTORE_PROJECT} and {@code LIVE_FIRESTORE_DB} are set (runs against live GCP
 *       Firestore).
 * </ul>
 */
public class FirestoreMigrationLiveScanTest {

  private static final List<String> EXPECTED_CUSTOMER_PATHS =
      Arrays.asList(
          // 5-level nested hierarchy (subcollections not present at root)
          "orgs/org1",
          "orgs/org1/depts/dept1",
          "orgs/org1/depts/dept1/teams/team1",
          "orgs/org1/depts/dept1/teams/team1/members/m1",
          "orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1",
          // Virtual-parent leaves (intermediate ancestors never created)
          "ghosts/nonexistent/subA/nonexistent2/subB/leaf1",
          "ghosts/nonexistent/subA/nonexistent2/subB/leaf2",
          // Same collection ID ("items") at depths 1, 2, 3
          "items/root1",
          "users/u1",
          "users/u1/items/sub1",
          "users/u1/orders/o1",
          "users/u1/orders/o1/items/deep1",
          // Customer docs containing "_ShadowJournal"
          "notes/about_ShadowJournal_backup",
          "users/u1/my_ShadowJournal_log/entry1",
          "users/u1/_ShadowJournal/doc1");

  private static final String INTERNAL_SHADOW_JOURNAL_PATH = "_ShadowJournal/internal_hash_001";
  private static final List<Document> COLLECTED_DOCS =
      Collections.synchronizedList(new ArrayList<>());

  private static class ExtractRelPathFn extends DoFn<Document, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      c.output(FirestoreMigrationPipeline.extractRelativeDocumentPath(c.element().getName()));
    }
  }

  private static class CollectDocsFn extends DoFn<Document, Void> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      COLLECTED_DOCS.add(c.element());
    }
  }

  /**
   * Mirrors Beam's {@code PartitionQueryResponseToRunQueryRequest} zero-split path when running
   * against the local Cloud Firestore Emulator (which does not implement the PartitionQuery RPC,
   * while fully implementing RunQuery for kindless all-descendants queries).
   */
  private static class PartitionRequestToRunQueryFn
      extends DoFn<PartitionQueryRequest, RunQueryRequest> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      PartitionQueryRequest req = c.element();
      c.output(
          RunQueryRequest.newBuilder()
              .setParent(req.getParent())
              .setStructuredQuery(req.getStructuredQuery())
              .build());
    }
  }

  @Test
  public void testFullDatabaseKindlessPartitionAndRunQuery_andSinkWrite() throws Exception {
    String emulatorHost = System.getenv("FIRESTORE_EMULATOR_HOST");
    String liveProject = System.getenv("LIVE_FIRESTORE_PROJECT");
    String liveDb = System.getenv("LIVE_FIRESTORE_DB");

    boolean useEmulator = emulatorHost != null && !emulatorHost.isEmpty();
    boolean useLive =
        !useEmulator
            && liveProject != null
            && !liveProject.isEmpty()
            && liveDb != null
            && !liveDb.isEmpty();

    Assume.assumeTrue(
        "Set FIRESTORE_EMULATOR_HOST or LIVE_FIRESTORE_PROJECT+LIVE_FIRESTORE_DB to run live scan verification",
        useEmulator || useLive);

    String srcProject = useEmulator ? "nested-src-project" : liveProject;
    String srcDb = useEmulator ? "(default)" : liveDb;
    String destProject = useEmulator ? "nested-dest-project" : liveProject;
    String destDb = useEmulator ? "(default)" : liveDb;

    Firestore srcFirestore = createFirestore(srcProject, srcDb, emulatorHost);
    Firestore destFirestore = useEmulator ? createFirestore(destProject, destDb, emulatorHost) : null;
    FirestoreClient sinkClient = createFirestoreClient(emulatorHost);

    try {
      // 1. Populate all nested subcollections, virtual-parent leaves, same-name collections,
      //    customer _ShadowJournal-like docs, and an internal root _ShadowJournal doc.
      for (String relPath : EXPECTED_CUSTOMER_PATHS) {
        Map<String, Object> data = new HashMap<>();
        data.put("path", relPath);
        data.put("depth", relPath.split("/").length / 2);
        srcFirestore.document(relPath).set(data).get();
      }
      srcFirestore
          .document(INTERNAL_SHADOW_JOURNAL_PATH)
          .set(Collections.singletonMap("internal", true))
          .get();

      // Verify virtual parents really do NOT exist in source DB.
      assertFalse(srcFirestore.document("ghosts/nonexistent").get().get().exists());
      assertFalse(
          srcFirestore.document("ghosts/nonexistent/subA/nonexistent2").get().get().exists());

      // 2. Run REAL Apache Beam DirectRunner pipeline with FirestoreIO PartitionQuery + RunQuery
      //    + ExtractDocumentFn + FilterShadowJournalFn.
      PipelineOptions opts = PipelineOptionsFactory.create();
      org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions beamFsOpts =
          opts.as(org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions.class);
      if (useEmulator) {
        beamFsOpts.setEmulatorHost(emulatorHost);
      } else {
        opts.as(org.apache.beam.sdk.extensions.gcp.options.GcpOptions.class).setProject(srcProject);
        beamFsOpts.setFirestoreDb(srcDb);
      }

      Pipeline p = Pipeline.create(opts);
      PCollection<PartitionQueryRequest> requests =
          FirestoreMigrationPipeline.createPartitionQueryRequests(p, srcProject, srcDb);
      PCollection<RunQueryRequest> runQueryRequests =
          useEmulator
              ? requests.apply("ToRunQueryRequest", ParDo.of(new PartitionRequestToRunQueryFn()))
              : requests.apply("PartitionQuery", FirestoreIO.v1().read().partitionQuery().build());
      PCollection<RunQueryResponse> responses =
          runQueryRequests.apply("RunQuery", FirestoreIO.v1().read().runQuery().build());
      PCollection<Document> scannedDocs =
          FirestoreMigrationPipeline.extractAndFilterDocuments(responses);

      PCollection<String> scannedRelPaths =
          scannedDocs.apply("ExtractRelativePaths", ParDo.of(new ExtractRelPathFn()));

      PAssert.that(scannedRelPaths).containsInAnyOrder(EXPECTED_CUSTOMER_PATHS);

      // Collect scanned docs for real FirestoreSink verification when running on emulator.
      COLLECTED_DOCS.clear();
      if (useEmulator) {
        scannedDocs.apply("CollectDocsForSink", ParDo.of(new CollectDocsFn()));
      }

      p.run().waitUntilFinish();

      // 3. On emulator, also migrate all scanned docs via real FirestoreSink into destProject
      //    and verify every single nested doc + virtual parent + delete works end-to-end!
      if (useEmulator) {
        assertEquals(EXPECTED_CUSTOMER_PATHS.size(), COLLECTED_DOCS.size());
        MigrationMetrics noopMetrics =
            new MigrationMetrics() {
              @Override
              public void recordOperation(Operation op) {}

              @Override
              public void recordLag(long lagMs) {}

              @Override
              public void recordPotentialLag(long lagMs) {}
            };
        FirestoreSink sink = new FirestoreSink(sinkClient, noopMetrics, destProject, destDb);
        List<FirestoreSink.Mutation> batch = new ArrayList<>();
        for (Document d : COLLECTED_DOCS) {
          com.google.protobuf.Timestamp ut = d.getUpdateTime();
          com.google.cloud.Timestamp ct =
              com.google.cloud.Timestamp.ofTimeSecondsAndNanos(ut.getSeconds(), ut.getNanos());
          batch.add(new FirestoreSink.Mutation(d.getName(), ct, d));
        }
        sink.processBatch(batch);

        // Verify all 15 customer docs exist in dest DB with exact fields!
        Set<String> verified = new HashSet<>();
        for (String relPath : EXPECTED_CUSTOMER_PATHS) {
          DocumentSnapshot snap = destFirestore.document(relPath).get().get();
          assertTrue("Destination missing nested doc: " + relPath, snap.exists());
          assertEquals(relPath, snap.getString("path"));
          verified.add(relPath);
        }
        assertEquals(EXPECTED_CUSTOMER_PATHS.size(), verified.size());

        // Virtual ancestors must remain non-existent in destination.
        assertFalse(destFirestore.document("ghosts/nonexistent").get().get().exists());
        // Source's internal _ShadowJournal entry must NOT have been copied as a customer doc.
        assertFalse(destFirestore.document(INTERNAL_SHADOW_JOURNAL_PATH).get().get().exists());

        // Verify delete on a 5-level nested doc via FirestoreSink leaves parent intact!
        String deleteSrcPath =
            "projects/"
                + srcProject
                + "/databases/"
                + srcDb
                + "/documents/orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1";
        sink.process(
            deleteSrcPath,
            com.google.cloud.Timestamp.ofTimeSecondsAndNanos(Long.MAX_VALUE / 1_000_000_000L, 0),
            null);
        assertFalse(
            destFirestore
                .document("orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1")
                .get()
                .get()
                .exists());
        assertTrue(
            destFirestore
                .document("orgs/org1/depts/dept1/teams/team1/members/m1")
                .get()
                .get()
                .exists());
      }
    } finally {
      srcFirestore.close();
      if (destFirestore != null) {
        destFirestore.close();
      }
      sinkClient.close();
    }
  }

  private static Firestore createFirestore(String project, String db, String emulatorHost) {
    FirestoreOptions.Builder builder =
        FirestoreOptions.newBuilder().setProjectId(project).setDatabaseId(db);
    if (emulatorHost != null && !emulatorHost.isEmpty()) {
      builder
          .setEmulatorHost(emulatorHost)
          .setCredentials(new FirestoreOptions.EmulatorCredentials());
    }
    return builder.build().getService();
  }

  private static FirestoreClient createFirestoreClient(String emulatorHost) throws Exception {
    if (emulatorHost != null && !emulatorHost.isEmpty()) {
      FirestoreSettings settings =
          FirestoreSettings.newBuilder()
              .setEndpoint(emulatorHost)
              .setCredentialsProvider(
                  FixedCredentialsProvider.create(new FirestoreOptions.EmulatorCredentials()))
              .setTransportChannelProvider(
                  InstantiatingGrpcChannelProvider.newBuilder()
                      .setEndpoint(emulatorHost)
                      .setChannelConfigurator(ManagedChannelBuilder::usePlaintext)
                      .build())
              .build();
      return FirestoreClient.create(settings);
    }
    return FirestoreClient.create();
  }
}
