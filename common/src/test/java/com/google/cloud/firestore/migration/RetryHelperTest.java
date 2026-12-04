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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class RetryHelperTest {

  private static final RetryHelper.Sleeper NOOP_SLEEPER = millis -> {};

  @Test
  public void testRunWithRetries_successFirstAttempt() {
    AtomicInteger executions = new AtomicInteger(0);
    String result =
        RetryHelper.runWithRetries(
            (context) -> {
              executions.incrementAndGet();
              return "success";
            },
            "test operation");

    assertEquals("success", result);
    assertEquals(1, executions.get());
  }

  @Test
  public void testRunWithRetries_retryOnContentionThenSuccess() {
    AtomicInteger executions = new AtomicInteger(0);
    String result =
        RetryHelper.runWithRetries(
            (context) -> {
              int attempt = executions.incrementAndGet();
              if (attempt == 1) {
                throw new StatusRuntimeException(
                    Status.ABORTED.withDescription("Aborted due to contention"));
              }
              return "success";
            },
            "test contention",
            RetryHelper.DEFAULT_MAX_RETRIES,
            10,
            100,
            NOOP_SLEEPER,
            d -> d);

    assertEquals("success", result);
    assertEquals(2, executions.get());
  }

  @Test
  public void testRunWithRetries_retryOnTransactionExpiredThenSuccess_andClearsTransactionId() {
    AtomicInteger executions = new AtomicInteger(0);
    List<ByteString> seenPrevTxIds = new ArrayList<>();
    String result =
        RetryHelper.runWithRetries(
            (context) -> {
              seenPrevTxIds.add(context.getPreviousTransactionId());
              int attempt = executions.incrementAndGet();
              if (attempt == 1) {
                context.setTransactionId(ByteString.copyFromUtf8("expired-tx-1"));
                throw new StatusRuntimeException(
                    Status.INVALID_ARGUMENT.withDescription(
                        "The referenced transaction has expired or is no longer valid."));
              }
              return "success";
            },
            "test expiry",
            RetryHelper.DEFAULT_MAX_RETRIES,
            10,
            100,
            NOOP_SLEEPER,
            d -> d);

    assertEquals("success", result);
    assertEquals(2, executions.get());
    assertNull("First attempt has no previous tx", seenPrevTxIds.get(0));
    assertNull("Expired transaction error must clear previousTransactionId", seenPrevTxIds.get(1));
  }

  @Test
  public void testRunWithRetries_failOnNonRetryableError() {
    AtomicInteger executions = new AtomicInteger(0);
    try {
      RetryHelper.runWithRetries(
          (context) -> {
            executions.incrementAndGet();
            throw new StatusRuntimeException(Status.PERMISSION_DENIED.withDescription("No permission"));
          },
          "test non-retryable");
      fail("Expected StatusRuntimeException to be thrown");
    } catch (Exception e) {
      assertTrue(e instanceof StatusRuntimeException);
      assertEquals(Status.Code.PERMISSION_DENIED, ((StatusRuntimeException) e).getStatus().getCode());
    }
    assertEquals(1, executions.get());
  }

  @Test
  public void testRunWithRetries_retriesGaxTransientAndInternalErrorsGenerously() {
    Status.Code[] retryableCodes = {
      Status.Code.ABORTED,
      Status.Code.UNAVAILABLE,
      Status.Code.DEADLINE_EXCEEDED,
      Status.Code.RESOURCE_EXHAUSTED,
      Status.Code.INTERNAL,
      Status.Code.UNKNOWN,
      Status.Code.CANCELLED
    };

    for (Status.Code code : retryableCodes) {
      AtomicInteger attempts = new AtomicInteger(0);
      ApiException apiEx =
          ApiExceptionFactory.createException(
              "Simulated " + code,
              new StatusRuntimeException(Status.fromCode(code)),
              GrpcStatusCode.of(code),
              false);

      String result =
          RetryHelper.runWithRetries(
              ctx -> {
                if (attempts.incrementAndGet() <= 3) {
                  throw apiEx;
                }
                return "ok-" + code;
              },
              "test-" + code,
              15,
              10,
              100,
              NOOP_SLEEPER,
              d -> d);

      assertEquals("ok-" + code, result);
      assertEquals("Expected 4 attempts for " + code, 4, attempts.get());
    }
  }

  @Test
  public void testRunWithRetries_retriesIoException() {
    AtomicInteger attempts = new AtomicInteger(0);
    String result =
        RetryHelper.runWithRetries(
            ctx -> {
              if (attempts.incrementAndGet() == 1) {
                throw new IOException("connection reset");
              }
              return "recovered";
            },
            "test-io",
            5,
            10,
            100,
            NOOP_SLEEPER,
            d -> d);

    assertEquals("recovered", result);
    assertEquals(2, attempts.get());
  }

  @Test
  public void testRunWithRetries_failsFastOnNonRetryableGaxAndGrpcStatuses() {
    Status.Code[] fatalCodes = {
      Status.Code.PERMISSION_DENIED,
      Status.Code.UNAUTHENTICATED,
      Status.Code.NOT_FOUND,
      Status.Code.FAILED_PRECONDITION,
      Status.Code.ALREADY_EXISTS,
      Status.Code.UNIMPLEMENTED,
      Status.Code.OUT_OF_RANGE,
      Status.Code.INVALID_ARGUMENT
    };

    for (Status.Code code : fatalCodes) {
      AtomicInteger attempts = new AtomicInteger(0);
      ApiException apiEx =
          ApiExceptionFactory.createException(
              "Fatal error " + code,
              new StatusRuntimeException(Status.fromCode(code).withDescription("bad request")),
              GrpcStatusCode.of(code),
              false);

      try {
        RetryHelper.runWithRetries(
            ctx -> {
              attempts.incrementAndGet();
              throw apiEx;
            },
            "fatal-" + code,
            15,
            10,
            100,
            NOOP_SLEEPER,
            d -> d);
        fail("Expected fatal error for " + code);
      } catch (ApiException caught) {
        assertEquals(1, attempts.get());
      }
    }
  }

  @Test
  public void testRunWithRetries_exhaustsMaxRetriesAndRethrows() {
    AtomicInteger attempts = new AtomicInteger(0);
    List<Long> recordedSleeps = new ArrayList<>();
    try {
      RetryHelper.runWithRetries(
          ctx -> {
            attempts.incrementAndGet();
            throw new StatusRuntimeException(Status.UNAVAILABLE.withDescription("backend down"));
          },
          "exhaust",
          15,
          200,
          10_000,
          recordedSleeps::add,
          d -> d);
      fail("Expected exception after exhausting retries");
    } catch (StatusRuntimeException e) {
      assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
    }
    assertEquals(16, attempts.get()); // 1 initial + 15 retries
    assertEquals(15, recordedSleeps.size());
    assertEquals(Long.valueOf(200L), recordedSleeps.get(0));
    assertEquals(Long.valueOf(10_000L), recordedSleeps.get(14));
  }

  @Test
  public void testRunWithRetries_interruptedExceptionFailsFastAndRestoresInterruptFlag() {
    AtomicInteger attempts = new AtomicInteger(0);
    try {
      RetryHelper.runWithRetries(
          ctx -> {
            attempts.incrementAndGet();
            throw new InterruptedException("stop");
          },
          "interrupt-test",
          5,
          10,
          100,
          NOOP_SLEEPER,
          d -> d);
      fail("Expected RuntimeException wrapping InterruptedException");
    } catch (RuntimeException e) {
      assertTrue(Thread.interrupted()); // clears flag after verifying it was restored
      assertEquals(1, attempts.get());
    }
    assertFalse(Thread.currentThread().isInterrupted());
  }
}
