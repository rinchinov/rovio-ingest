/*
 * Copyright 2021 Rovio Entertainment Corporation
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
package com.rovio.ingest.reader;

import com.rovio.ingest.WriterContext.ConfKeys;
import com.rovio.ingest.util.azure.LocalAzureAccountConfig;
import com.rovio.ingest.util.azure.LocalAzureClientFactory;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import org.apache.druid.segment.loading.LoadSpec;
import org.apache.druid.segment.loading.LocalDataSegmentPuller;
import org.apache.druid.segment.loading.LocalLoadSpec;
import org.apache.druid.segment.loading.SegmentLoadingException;
import org.apache.druid.storage.azure.AzureByteSource;
import org.apache.druid.storage.azure.AzureDataSegmentPuller;
import org.apache.druid.storage.azure.AzureLoadSpec;
import org.apache.druid.storage.azure.AzureStorage;
import org.apache.druid.storage.hdfs.HdfsDataSegmentPuller;
import org.apache.druid.storage.hdfs.HdfsLoadSpec;
import org.apache.druid.storage.s3.NoopServerSideEncryption;
import org.apache.druid.storage.s3.S3DataSegmentPuller;
import org.apache.druid.storage.s3.S3LoadSpec;
import org.apache.druid.storage.s3.ServerSideEncryptingAmazonS3;
import org.apache.druid.timeline.DataSegment;
import org.apache.hadoop.conf.Configuration;

import java.io.File;
import java.util.Map;

import static java.lang.String.format;

/**
 * Downloads a segment from deep storage into a local directory. The mirror image of
 * {@link com.rovio.ingest.util.SegmentStorageUpdater#createPusher}: the load spec recorded in the
 * segment payload says where the segment is, this turns it back into files on disk.
 *
 * <p>Spike status: exercised end to end for local deep storage only. The s3, azure and hdfs
 * branches are built from the same config keys as the pusher but are untested.
 */
public class SegmentPuller {

    private SegmentPuller() {
    }

    public static void pull(DataSegment segment, ReaderContext context, File destinationDir) throws SegmentLoadingException {
        makeLoadSpec(segment, context).loadSegment(destinationDir);
    }

    private static LoadSpec makeLoadSpec(DataSegment segment, ReaderContext context) {
        Map<String, Object> loadSpec = segment.getLoadSpec();
        String type = (String) loadSpec.get("type");

        if ("local".equals(type)) {
            return new LocalLoadSpec(new LocalDataSegmentPuller(), (String) loadSpec.get("path"));
        } else if ("s3_zip".equals(type)) {
            ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
                    AmazonS3ClientBuilder.defaultClient(), new NoopServerSideEncryption());
            return new S3LoadSpec(new S3DataSegmentPuller(s3),
                    (String) loadSpec.get("bucket"),
                    (String) loadSpec.get("key"));
        } else if ("azure".equals(type)) {
            AzureStorage azureStorage = new AzureStorage(new LocalAzureClientFactory(azureAccountConfig(context)));
            AzureDataSegmentPuller puller = new AzureDataSegmentPuller(
                    (container, blobPath) -> new AzureByteSource(azureStorage, container, blobPath),
                    azureAccountConfig(context));
            return new AzureLoadSpec((String) loadSpec.get("containerName"),
                    (String) loadSpec.get("blobPath"),
                    puller);
        } else if ("hdfs".equals(type)) {
            return new HdfsLoadSpec(new HdfsDataSegmentPuller(new Configuration(true)),
                    (String) loadSpec.get("path"));
        }

        throw new UnsupportedOperationException(format("Unsupported deep storage load spec type: %s", type));
    }

    private static LocalAzureAccountConfig azureAccountConfig(ReaderContext context) {
        LocalAzureAccountConfig config = new LocalAzureAccountConfig();
        config.setAccount(context.getOption(ConfKeys.DEEP_STORAGE_AZURE_ACCOUNT, null));
        String key = context.getOption(ConfKeys.DEEP_STORAGE_AZURE_KEY, null);
        if (key != null && !key.isEmpty()) {
            config.setKey(key);
        }
        String token = context.getOption(ConfKeys.DEEP_STORAGE_AZURE_SHAREDACCESSSTORAGETOKEN, null);
        if (token != null && !token.isEmpty()) {
            config.setSharedAccessStorageToken(token);
        }
        String managedIdentityClientId = context.getOption(ConfKeys.DEEP_STORAGE_AZURE_MANAGEDIDENTITYCLIENTID, null);
        if (managedIdentityClientId != null && !managedIdentityClientId.isEmpty()) {
            config.setManagedIdentityClientId(managedIdentityClientId);
        }
        config.setEndpointSuffix(context.getOption(ConfKeys.DEEP_STORAGE_AZURE_ENDPOINTSUFFIX, "core.windows.net"));
        config.setUseAzureCredentialsChain(Boolean.parseBoolean(
                context.getOption(ConfKeys.DEEP_STORAGE_AZURE_USEAZURECRENDENTIALSCHAIN, "false")));
        config.setProtocol(context.getOption(ConfKeys.DEEP_STORAGE_AZURE_PROTOCOL, "https"));
        config.setMaxTries(Integer.parseInt(context.getOption(ConfKeys.DEEP_STORAGE_AZURE_MAXTRIES, "3")));
        return config;
    }
}
