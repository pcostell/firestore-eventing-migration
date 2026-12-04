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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.core.ApiFutures;
import com.google.cloud.firestore.CollectionReference;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.WriteBatch;
import com.google.cloud.functions.HttpRequest;
import com.google.cloud.functions.HttpResponse;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.StringReader;
import java.io.StringWriter;
import java.util.Collections;
import java.util.LinkedHashMap;
import org.junit.Test;

public class TrafficGeneratorAppTest {

    @Test
    public void testParseAndDeduplicateOperations_keepsLastOpPerDoc() {
        String body = "doc1=insert\ndoc2=update\ndoc1=delete\ndoc3=insert\n\ndoc2=insert\n";
        LinkedHashMap<String, String> parsed = TrafficGeneratorApp.parseAndDeduplicateOperations(body);

        assertEquals(3, parsed.size());
        assertEquals("delete", parsed.get("doc1"));
        assertEquals("insert", parsed.get("doc2"));
        assertEquals("insert", parsed.get("doc3"));
    }

    @Test
    public void testParseAndDeduplicateOperations_rejectsInvalidLines() {
        try {
            TrafficGeneratorApp.parseAndDeduplicateOperations("doc1=invalid_op");
            fail("Expected IllegalArgumentException for invalid op");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("Invalid operation"));
        }
    }

    @Test
    public void testService_chunksRequestsExceeding500OpsIntoMultipleWriteBatches() throws Exception {
        Firestore db = mock(Firestore.class);
        CollectionReference col = mock(CollectionReference.class);
        DocumentReference docRef = mock(DocumentReference.class);
        WriteBatch batch = mock(WriteBatch.class);

        when(db.collection("load_test_data")).thenReturn(col);
        when(col.document(anyString())).thenReturn(docRef);
        when(db.batch()).thenReturn(batch);
        when(batch.commit()).thenReturn(ApiFutures.immediateFuture(Collections.emptyList()));

        StringBuilder body = new StringBuilder();
        for (int i = 0; i < 650; i++) {
            body.append("doc-").append(i).append("=insert\n");
        }

        HttpRequest req = mock(HttpRequest.class);
        HttpResponse resp = mock(HttpResponse.class);
        StringWriter out = new StringWriter();
        when(req.getReader()).thenReturn(new BufferedReader(new StringReader(body.toString())));
        when(resp.getWriter()).thenReturn(new BufferedWriter(out));

        TrafficGeneratorApp app = new TrafficGeneratorApp(db, "load_test_data");
        app.service(req, resp);

        verify(db, times(2)).batch();
        verify(batch, times(2)).commit();
        verify(batch, times(650)).set(any(DocumentReference.class), any());
        verify(resp).setStatusCode(200);
    }
}
