/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.streaming.CassandraStreamHeader.CassandraStreamHeaderSerializer;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.CompressionMetadata.Chunk;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.SerializationUtils;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class CassandraStreamHeaderTest
{
    public static final String KEYSPACE = "CassandraStreamHeaderTest";
    public static final String CF_COMPRESSED = "compressed";

    private static SSTableReader sstable;
    private static ColumnFamilyStore store;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_COMPRESSED).compression(CompressionParams.DEFAULT));

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        store = keyspace.getColumnFamilyStore(CF_COMPRESSED);

        // insert data and compact to a single sstable
        CompactionManager.instance.disableAutoCompaction();
        for (int j = 0; j < 10; j++)
        {
            new RowUpdateBuilder(store.metadata(), j, String.valueOf(j))
            .clustering("0")
            .add("val", ByteBufferUtil.EMPTY_BYTE_BUFFER)
            .build()
            .applyUnsafe();
        }
        Util.flush(store);
        CompactionManager.instance.performMaximal(store, false);

        sstable = store.getLiveSSTables().iterator().next();
    }

    @Test
    public void zeroCopyStreamingHeaderDoesNotRequestCompressionMetadata()
    {
        assertTrue(sstable.compression);
        List<Range<Token>> ranges = Collections.singletonList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.last.getToken()));
        SSTableReader reader = spy(sstable);
        CassandraOutgoingFile file = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, new Ref<>(reader, null),
                                                               sstable.getPositionsForRanges(ranges), ranges, sstable.estimatedKeys());
        try
        {
            assertTrue(file.computeShouldStreamEntireSSTables());
            verify(reader, never()).getCompressionMetadata();
        }
        finally
        {
            file.finish();
        }
    }

    @Test
    public void partialHeaderDoesNotMaterializeChunks() throws IOException
    {
        CompressionMetadata metadata = spy(sstable.getCompressionMetadata());
        // Two disjoint sections in the same chunk must send that chunk only once.
        List<SSTableReader.PartitionPositionBounds> sections = Arrays.asList(new SSTableReader.PartitionPositionBounds(0, 1),
                                                                            new SSTableReader.PartitionPositionBounds(2, 3));
        CompressionInfo info = CompressionInfo.newLazyInstance(metadata, sections);
        Chunk chunk = metadata.chunkFor(0);
        assertEquals(chunk.length + 4L, info.getTotalSize());
        assertLegacyChunkHeader(info, chunk);
        verify(metadata, never()).getChunksForSections(sections);
    }

    @Test
    public void sparseLegacyChunkHeaderRoundTrips() throws IOException
    {
        Chunk[] chunks = { new Chunk(99, 10), new Chunk(113, 20), new Chunk(1L << 34, 8), new Chunk(1L << 40, 16) };
        assertLegacyChunkHeader(CompressionInfo.newInstance(chunks, CompressionParams.DEFAULT), chunks);
        assertLegacyChunkHeader(CompressionInfo.newInstance(new Chunk[0], CompressionParams.DEFAULT));
    }

    @Test
    public void fragmentedHeaderPreservesOffsetsAndLongTotal() throws IOException
    {
        Chunk[] chunks = new Chunk[2048];
        int length = 1 << 20;
        for (int i = 0; i < chunks.length; i++)
            chunks[i] = new Chunk((1L << 33) + 2L * i * length, length);

        CompressionInfo info = CompressionInfo.newInstance(chunks, CompressionParams.lz4(length));
        assertEquals((long) chunks.length * (length + Integer.BYTES), info.getTotalSize());
        assertLegacyChunkHeader(info, chunks);
    }

    @Test
    public void chunkOffsetsRoundTripWithGapsAtDifferentPositions() throws IOException
    {
        // Exercise a nonzero first offset, variable lengths, and a gap at every possible
        // position (including no gap). Later chunks can be adjacent again.
        for (int firstGap = 1; firstGap <= 9; firstGap++)
        {
            Chunk[] chunks = new Chunk[9];
            long offset = 1L << 34;
            for (int i = 0; i < chunks.length; i++)
            {
                if (i == firstGap || i == firstGap + 2)
                    offset += 100;
                int length = 11 + i;
                chunks[i] = new Chunk(offset, length);
                offset += length + Integer.BYTES;
            }
            assertLegacyChunkHeader(CompressionInfo.newInstance(chunks, CompressionParams.DEFAULT), chunks);
        }
    }

    private static void assertLegacyChunkHeader(CompressionInfo info, Chunk... expected) throws IOException
    {
        int version = MessagingService.current_version;
        try (DataOutputBuffer legacy = new DataOutputBuffer(); DataOutputBuffer actual = new DataOutputBuffer())
        {
            legacy.writeInt(expected.length);
            for (Chunk chunk : expected)
                Chunk.serializer.serialize(chunk, legacy, version);
            CompressionParams.serializer.serialize(info.parameters(), legacy, version);
            CompressionInfo.serializer.serialize(info, actual, version);
            assertEquals(legacy.buffer(), actual.buffer());
            assertEquals(legacy.getLength(), CompressionInfo.serializer.serializedSize(info, version));
            // The receive-only reader accepts the same bytes but exposes no source offsets.
            try (DataInputBuffer in = new DataInputBuffer(legacy.buffer(), false))
            {
                IncomingCompressionInfo incoming = IncomingCompressionInfo.deserialize(in, version);
                assertEquals(expected.length, incoming.lengths.length);
                for (int i = 0; i < expected.length; i++)
                    assertEquals(expected[i].length, incoming.lengths[i]);
                assertEquals(info.parameters(), incoming.parameters);
                assertEquals(info.getTotalSize(), incoming.totalSize);
                assertEquals(-1, in.read());
            }
            try (DataInputBuffer in = new DataInputBuffer(legacy.buffer(), false))
            {
                CompressionInfo received = CompressionInfo.serializer.deserialize(in, version);
                assertArrayEquals(expected, received.chunks());
                actual.clear();
                CompressionInfo.serializer.serialize(received, actual, version);
                assertEquals(legacy.buffer(), actual.buffer());
                assertEquals(info.getTotalSize(), received.getTotalSize());
            }
        }
    }

    @Test
    public void incomingHeaderReadsLegacyFileModes() throws IOException
    {
        for (boolean entire : new boolean[]{ false, true })
        {
            for (boolean compressed : new boolean[]{ false, true })
            {
                CassandraStreamHeader full = header(entire, compressed);
                int version = MessagingService.current_version;
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    CassandraStreamHeader.serializer.serialize(full, out, version);
                    out.writeInt(0x12345678); // first bytes after the header
                    try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                    {
                        CassandraStreamHeader.Incoming incoming = CassandraStreamHeaderSerializer.deserializeIncoming(in, version);
                        assertEquals(compressed && !entire, incoming.compression != null);
                        if (compressed && !entire)
                        {
                            StreamMessageHeader message = new StreamMessageHeader(full.tableId, null, null, false, 0, 0, 0L, null);
                            CassandraCompressedStreamReader reader = incoming.compressedReader(message, mock(StreamSession.class));
                            assertEquals(full.sections, reader.sections);
                            assertEquals(full.size(), reader.totalSize());
                            assertEquals(full.version, reader.inputVersion);
                            assertEquals(full.format, reader.format);
                            assertEquals(full.serializationHeader, reader.header);
                            assertEquals(full.estimatedKeys, reader.estimatedKeys);
                            assertEquals(full.sstableLevel, reader.sstableLevel);
                            assertThatThrownBy(incoming::fileHeader).isInstanceOf(IllegalStateException.class);
                        }
                        else
                        {
                            CassandraStreamHeader decoded = incoming.fileHeader();
                            assertEquals(full.isEntireSSTable, decoded.isEntireSSTable);
                            assertEquals(full.tableId, decoded.tableId);
                            assertEquals(full.sections, decoded.sections);
                            assertEquals(full.firstKey, decoded.firstKey);
                            assertEquals(full.componentManifest, decoded.componentManifest);
                            assertEquals(full.size(), decoded.size());
                            assertNull(decoded.compressionInfo);
                        }
                        assertEquals(0x12345678, in.readInt());
                    }
                }
            }
        }
    }

    @Test
    public void transferedSizeWithCompressionTest()
    {
        // compression info is lazily initialized to reduce GC, compute size based on compressionMetadata
        CassandraStreamHeader header = header(false, true);
        long transferedSize = header.size();
        assertEquals(transferedSize, header.calculateSize());

        // computing file chunks before sending over network, and verify size is the same
        header.compressionInfo.chunks();
        assertEquals(transferedSize, header.calculateSize());

        SerializationUtils.assertSerializationCycle(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void transferedSizeWithZeroCopyStreamingTest()
    {
        // Older senders include compression info even for entire files; it must not affect the transfer size.
        CassandraStreamHeader header = header(true, true);
        long transferedSize = header.size();
        assertEquals(ComponentManifest.create(sstable.descriptor).totalSize(), transferedSize);
        assertEquals(transferedSize, header.calculateSize());

        // verify that computing file chunks doesn't change transferred size for ZCS
        header.compressionInfo.chunks();
        assertEquals(transferedSize, header.calculateSize());

        SerializationUtils.assertSerializationCycle(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void transferedSizeWithoutCompressionTest()
    {
        // verify section size is used as transferred size
        CassandraStreamHeader header = header(false, false);
        long transferedSize = header.size();
        assertNull(header.compressionInfo);
        assertEquals(sstable.uncompressedLength(), transferedSize);
        assertEquals(transferedSize, header.calculateSize());

        SerializationUtils.assertSerializationCycle(header, CassandraStreamHeader.serializer);
    }

    private CassandraStreamHeader header(boolean entireSSTable, boolean compressed)
    {
        List<Range<Token>> requestedRanges = Collections.singletonList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.last.getToken()));
        requestedRanges = Range.normalize(requestedRanges);

        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CompressionInfo compressionInfo = compressed ? CompressionInfo.newLazyInstance(sstable.getCompressionMetadata(), sections)
                                                     : null;

        TableMetadata metadata = store.metadata();
        SerializationHeader.Component serializationHeader = SerializationHeader.makeWithoutStats(metadata).toComponent();
        ComponentManifest componentManifest = entireSSTable ? ComponentManifest.create(sstable.descriptor) : null;
        DecoratedKey firstKey = entireSSTable ? sstable.first : null;
        return CassandraStreamHeader.builder()
                                    .withSSTableFormat(SSTableFormat.Type.BIG)
                                    .withSSTableVersion(BigFormat.latestVersion)
                                    .withSSTableLevel(0)
                                    .withEstimatedKeys(10)
                                    .withCompressionInfo(compressionInfo)
                                    .withSections(sections)
                                    .isEntireSSTable(entireSSTable)
                                    .withComponentManifest(componentManifest)
                                    .withFirstKey(firstKey)
                                    .withSerializationHeader(serializationHeader)
                                    .withTableId(metadata.id)
                                    .build();
    }

    @Test
    public void serializerTest()
    {
        String ddl = "CREATE TABLE tbl (k INT PRIMARY KEY, v INT)";
        TableMetadata metadata = CreateTableStatement.parse(ddl, "ks").build();
        CassandraStreamHeader header =
            CassandraStreamHeader.builder()
                                 .withSSTableFormat(SSTableFormat.Type.BIG)
                                 .withSSTableVersion(BigFormat.latestVersion)
                                 .withSSTableLevel(0)
                                 .withEstimatedKeys(0)
                                 .withSections(Collections.emptyList())
                                 .withSerializationHeader(SerializationHeader.makeWithoutStats(metadata).toComponent())
                                 .withTableId(metadata.id)
                                 .build();

        SerializationUtils.assertSerializationCycle(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void serializerTest_EntireSSTableTransfer()
    {
        String ddl = "CREATE TABLE tbl (k INT PRIMARY KEY, v INT)";
        TableMetadata metadata = CreateTableStatement.parse(ddl, "ks").build();

        ComponentManifest manifest = new ComponentManifest(new LinkedHashMap<Component, Long>() {{ put(Component.DATA, 100L); }});

        CassandraStreamHeader header =
            CassandraStreamHeader.builder()
                                 .withSSTableFormat(SSTableFormat.Type.BIG)
                                 .withSSTableVersion(BigFormat.latestVersion)
                                 .withSSTableLevel(0)
                                 .withEstimatedKeys(0)
                                 .withSections(Collections.emptyList())
                                 .withSerializationHeader(SerializationHeader.makeWithoutStats(metadata).toComponent())
                                 .withComponentManifest(manifest)
                                 .isEntireSSTable(true)
                                 .withFirstKey(Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER))
                                 .withTableId(metadata.id)
                                 .build();

        SerializationUtils.assertSerializationCycle(header, new TestableCassandraStreamHeaderSerializer());
    }

    private static class TestableCassandraStreamHeaderSerializer extends CassandraStreamHeaderSerializer
    {
        @Override
        public CassandraStreamHeader deserialize(DataInputPlus in, int version) throws IOException
        {
            return deserialize(in, version, tableId -> Murmur3Partitioner.instance);
        }
    }
}
