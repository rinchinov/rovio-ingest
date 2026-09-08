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

import com.rovio.ingest.model.DbType;
import org.apache.druid.metadata.MetadataStorageConnectorConfig;
import org.apache.druid.metadata.MetadataStorageTablesConfig;
import org.apache.druid.metadata.storage.mysql.MySQLConnector;
import org.apache.druid.metadata.storage.mysql.MySQLConnectorDriverConfig;
import org.apache.druid.metadata.storage.mysql.MySQLConnectorSslConfig;
import org.apache.druid.metadata.storage.postgresql.PostgreSQLConnector;
import org.apache.druid.metadata.storage.postgresql.PostgreSQLConnectorConfig;
import org.apache.druid.metadata.storage.postgresql.PostgreSQLTablesConfig;
import org.apache.druid.metadata.SQLMetadataConnector;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.Partitions;
import org.apache.druid.timeline.SegmentTimeline;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

import static com.rovio.ingest.DataSegmentCommitMessage.MAPPER;
import static java.lang.String.format;

/**
 * Finds the segments a read should cover: used segments of the datasource overlapping the requested
 * interval, with overshadowed ones dropped.
 */
public class SegmentFinder {

    // start/end are stored as ISO-8601 strings in UTC, so lexicographic comparison is chronological.
    private static final String SELECT_USED_SEGMENTS =
            "SELECT payload FROM %1$s WHERE dataSource = :dataSource AND used = true "
                    + "AND start < :end AND %2$send%2$s > :start";

    private SegmentFinder() {
    }

    public static List<DataSegment> findSegments(ReaderContext context) {
        SQLMetadataConnector connector = makeSqlConnector(context);
        String segmentsTable = MetadataStorageTablesConfig.fromBase(context.getMetadataDbTableBase()).getSegmentsTable();

        List<DataSegment> segments = connector.getDBI().withHandle(handle ->
                handle.createQuery(format(SELECT_USED_SEGMENTS, segmentsTable, connector.getQuoteString()))
                        .bind("dataSource", context.getDataSource())
                        .bind("start", context.getInterval().getStart().toString())
                        .bind("end", context.getInterval().getEnd().toString())
                        .map((index, r, ctx) -> {
                            try {
                                return MAPPER.readValue(r.getBytes("payload"), DataSegment.class);
                            } catch (IOException e) {
                                throw new UncheckedIOException("Failed to deserialize segment payload", e);
                            }
                        })
                        .list());

        // Several versions of the same interval can be marked used at once; only the newest
        // unshadowed set is live, and reading them all would duplicate rows.
        return new ArrayList<>(SegmentTimeline.forSegments(segments)
                .findNonOvershadowedObjectsInInterval(context.getInterval(), Partitions.ONLY_COMPLETE));
    }

    // Duplicated from MetadataUpdater, which builds the same connector from a WriterContext.
    // A non-spike version would extract this into one factory shared by both paths.
    private static SQLMetadataConnector makeSqlConnector(ReaderContext context) {
        MetadataStorageConnectorConfig connectorConfig = new MetadataStorageConnectorConfig() {
            @Override
            public String getConnectURI() {
                return context.getMetadataDbUri();
            }

            @Override
            public String getUser() {
                return context.getMetadataDbUser();
            }

            @Override
            public String getPassword() {
                return context.getMetadataDbPass();
            }
        };
        MetadataStorageTablesConfig tablesConfig = MetadataStorageTablesConfig.fromBase(context.getMetadataDbTableBase());

        switch (DbType.from(context.getMetadataDbType())) {
            case Mysql:
                return new MySQLConnector(() -> connectorConfig,
                        () -> tablesConfig,
                        new MySQLConnectorSslConfig(),
                        new MySQLConnectorDriverConfig());
            case Postgres:
                return new PostgreSQLConnector(() -> connectorConfig,
                        () -> tablesConfig,
                        new PostgreSQLConnectorConfig(),
                        new PostgreSQLTablesConfig());
            default:
                throw new IllegalArgumentException("Failed to instantiate the SQL connector");
        }
    }
}
