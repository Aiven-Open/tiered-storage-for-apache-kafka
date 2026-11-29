/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.tieredstorage.storage.s3;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Map;

import io.aiven.kafka.tieredstorage.storage.StorageBackendException;
import io.aiven.kafka.tieredstorage.storage.TestObjectKey;

import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.model.NoSuchUploadException;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.head;
import static com.github.tomakehurst.wiremock.client.WireMock.headRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.stubFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.verify;
import static com.github.tomakehurst.wiremock.common.ContentTypes.CONTENT_TYPE;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * S3 can respond to CompleteMultipartUpload with 200 and an InternalError body although the upload gets completed.
 * The SDK retries the call, and the retry fails with NoSuchUpload.
 */
@WireMockTest
class S3CompleteMultipartUploadRetryTest {
    private static final String APPLICATION_XML = "application/xml";
    private static final String BUCKET_NAME = "test-bucket";
    private static final TestObjectKey OBJECT_KEY = new TestObjectKey("key");
    private static final String OBJECT_PATH = "/" + BUCKET_NAME + "/" + OBJECT_KEY.value();
    private static final String UPLOAD_ID = "testUploadId";
    private static final String COMPLETE_SCENARIO = "complete-multipart-upload";
    private static final String UPLOAD_GONE = "upload-gone";
    private static final int UPLOAD_PART_SIZE = 5 * 1024 * 1024;
    private static final int UPLOAD_SIZE = UPLOAD_PART_SIZE + 1;

    private S3Storage storage;

    @BeforeEach
    void setUp(final WireMockRuntimeInfo wmRuntimeInfo) {
        storage = new S3Storage();
        storage.configure(Map.of(
            "s3.bucket.name", BUCKET_NAME,
            "s3.region", Region.US_EAST_1.id(),
            "s3.endpoint.url", wmRuntimeInfo.getHttpBaseUrl(),
            "s3.path.style.access.enabled", "true",
            "aws.credentials.provider.class", AnonymousCredentialsProvider.class.getName(),
            "s3.multipart.upload.part.size", UPLOAD_PART_SIZE
        ));

        // CreateMultipartUpload: POST /{Key}?uploads
        stubFor(post(urlPathEqualTo(OBJECT_PATH))
            .withQueryParam("uploads", equalTo(""))
            .willReturn(aResponse().withStatus(HttpStatusCode.OK)
                .withHeader(CONTENT_TYPE, APPLICATION_XML)
                .withBody("<InitiateMultipartUploadResult>"
                    + "<UploadId>" + UPLOAD_ID + "</UploadId>"
                    + "</InitiateMultipartUploadResult>")));

        // UploadPart: PUT /{Key}?partNumber={PartNumber}&uploadId={UploadId}
        stubFor(put(urlPathEqualTo(OBJECT_PATH))
            .withQueryParam("uploadId", equalTo(UPLOAD_ID))
            .willReturn(aResponse().withStatus(HttpStatusCode.OK).withHeader("ETag", "\"etag\"")));

        // CompleteMultipartUpload: POST /{Key}?uploadId={UploadId}
        stubFor(post(urlPathEqualTo(OBJECT_PATH))
            .withQueryParam("uploadId", equalTo(UPLOAD_ID))
            .inScenario(COMPLETE_SCENARIO)
            .whenScenarioStateIs(STARTED)
            .willReturn(aResponse().withStatus(HttpStatusCode.OK)
                .withHeader(CONTENT_TYPE, APPLICATION_XML)
                .withBody("<Error><Code>InternalError</Code></Error>"))
            .willSetStateTo(UPLOAD_GONE));
        stubFor(post(urlPathEqualTo(OBJECT_PATH))
            .withQueryParam("uploadId", equalTo(UPLOAD_ID))
            .inScenario(COMPLETE_SCENARIO)
            .whenScenarioStateIs(UPLOAD_GONE)
            .willReturn(aResponse().withStatus(HttpStatusCode.NOT_FOUND)
                .withHeader(CONTENT_TYPE, APPLICATION_XML)
                .withBody("<Error><Code>NoSuchUpload</Code></Error>")));

        // AbortMultipartUpload: DELETE /{Key}?uploadId={UploadId}, must not be called
        stubFor(delete(anyUrl()).willReturn(aResponse().withStatus(HttpStatusCode.NO_CONTENT)));
    }

    @AfterEach
    void tearDown() throws Exception {
        storage.close();
    }

    @Test
    void uploadSucceedsWhenObjectIsPresent() throws Exception {
        stubFor(head(urlPathEqualTo(OBJECT_PATH))
            .willReturn(aResponse().withStatus(HttpStatusCode.OK)
                .withHeader("Content-Length", Integer.toString(UPLOAD_SIZE))));

        assertThat(storage.upload(newInputStream(), OBJECT_KEY)).isEqualTo(UPLOAD_SIZE);

        verifyCompleteRetriedAndObjectChecked();
    }

    @Test
    void uploadFailsWhenObjectIsMissing() {
        stubFor(head(urlPathEqualTo(OBJECT_PATH))
            .willReturn(aResponse().withStatus(HttpStatusCode.NOT_FOUND)));

        assertThatThrownBy(() -> storage.upload(newInputStream(), OBJECT_KEY))
            .isInstanceOf(StorageBackendException.class)
            .cause()
            .isInstanceOf(IOException.class)
            .cause()
            .isInstanceOf(NoSuchUploadException.class)
            // Only the first attempt, added by the SDK. HEAD 404 means a missing object, not a failed check.
            .satisfies(e -> assertThat(e.getSuppressed()).singleElement()
                .extracting(Throwable::getMessage).asString()
                .contains("Request attempt 1 failure", "Status Code: 200"));

        verifyCompleteRetriedAndObjectChecked();
    }

    private static void verifyCompleteRetriedAndObjectChecked() {
        verify(2, postRequestedFor(urlPathEqualTo(OBJECT_PATH)).withQueryParam("uploadId", equalTo(UPLOAD_ID)));
        verify(1, headRequestedFor(anyUrl()));
        verify(1, headRequestedFor(urlPathEqualTo(OBJECT_PATH)));
        verify(0, deleteRequestedFor(anyUrl()));
    }

    private static ByteArrayInputStream newInputStream() {
        return new ByteArrayInputStream(new byte[UPLOAD_SIZE]);
    }
}
