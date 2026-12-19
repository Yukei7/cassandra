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
import java.util.List;
import java.util.Objects;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.CompressionMetadata.Chunk;
import org.apache.cassandra.io.compress.CompressionMetadata.ChunkCursor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.CompressionParams;

/**
 * Container that carries compression parameters and chunks to decompress data from stream.
 */
public abstract class CompressionInfo
{
    public static final IVersionedSerializer<CompressionInfo> serializer = new CompressionInfoSerializer();

    /**
     * Returns the compression parameters.
     *
     * @return the compression parameters.
     */
    public abstract CompressionParams parameters();

    /**
     * Returns the offset and length of the file chunks.
     *
     * @return the offset and length of the file chunks.
     */
    public abstract CompressionMetadata.Chunk[] chunks();

    int chunkCount()
    {
        return chunks().length;
    }

    ChunkCursor chunkCursor()
    {
        Chunk[] array = chunks();
        return new ChunkCursor()
        {
            private int index = -1;

            @Override
            public boolean advance()
            {
                return ++index < array.length;
            }

            @Override
            public long offset()
            {
                return array[index].offset;
            }

            @Override
            public int length()
            {
                return array[index].length;
            }
        };
    }

    /**
     * Computes the size of the file to transfer.
     *
     * @return the size of the file in bytes
     */
    public long getTotalSize()
    {
        long size = 0;
        for (CompressionMetadata.Chunk chunk : chunks())
        {
            size += (long) chunk.length + 4; // 4 bytes for CRC
        }
        return size;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof CompressionInfo))
            return false;

        CompressionInfo that = (CompressionInfo) o;

        if (!Objects.equals(parameters(), that.parameters()) || chunkCount() != that.chunkCount())
            return false;
        ChunkCursor left = chunkCursor();
        ChunkCursor right = that.chunkCursor();
        while (left.advance())
        {
            if (!right.advance() || left.offset() != right.offset() || left.length() != right.length())
                return false;
        }
        return !right.advance();
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(parameters(), chunkCount());
    }

    /**
     * Create a {@code CompressionInfo} instance which is fully initialized.
     *
     * @param chunks the file chunks
     * @param parameters the compression parameters
     */
    public static CompressionInfo newInstance(CompressionMetadata.Chunk[] chunks, CompressionParams parameters)
    {
        assert chunks != null && parameters != null;

        return new CompressionInfo()
        {
            @Override
            public Chunk[] chunks()
            {
                return chunks;
            }

            @Override
            public CompressionParams parameters()
            {
                return parameters;
            }
        };
    }

    /** The outgoing file holds the SSTable reference while this view reads its compression metadata. */
    static CompressionInfo newLazyInstance(CompressionMetadata metadata, List<SSTableReader.PartitionPositionBounds> sections)
    {
        if (metadata == null)
            return null;

        return new CompressionInfo()
        {
            @Override
            public Chunk[] chunks()
            {
                Chunk[] result = new Chunk[chunkCount()];
                ChunkCursor cursor = chunkCursor();
                for (int i = 0; cursor.advance(); i++)
                    result[i] = new Chunk(cursor.offset(), cursor.length());
                return result;
            }

            @Override
            int chunkCount()
            {
                return metadata.chunkCountForSections(sections);
            }

            @Override
            ChunkCursor chunkCursor()
            {
                return metadata.chunksForSections(sections);
            }

            @Override
            public CompressionParams parameters()
            {
                return metadata.parameters;
            }

            @Override
            public long getTotalSize()
            {
                return metadata.getTotalSizeForSections(sections);
            }
        };
    }

    IncomingCompressionInfo forInput()
    {
        int[] lengths = new int[chunkCount()];
        long size = 0;
        ChunkCursor cursor = chunkCursor();
        for (int i = 0; cursor.advance(); i++)
        {
            lengths[i] = cursor.length();
            size += (long) lengths[i] + Integer.BYTES;
        }
        return new IncomingCompressionInfo(lengths, parameters(), size);
    }

    static class CompressionInfoSerializer implements IVersionedSerializer<CompressionInfo>
    {
        public void serialize(CompressionInfo info, DataOutputPlus out, int version) throws IOException
        {
            if (info == null)
            {
                out.writeInt(-1);
                return;
            }

            out.writeInt(info.chunkCount());
            ChunkCursor chunks = info.chunkCursor();
            while (chunks.advance())
            {
                out.writeLong(chunks.offset());
                out.writeInt(chunks.length());
            }
            // compression params
            CompressionParams.serializer.serialize(info.parameters(), out, version);
        }

        public CompressionInfo deserialize(DataInputPlus in, int version) throws IOException
        {
            // chunks
            int chunkCount = in.readInt();
            if (chunkCount < 0)
                return null;

            CompressionMetadata.Chunk[] chunks = new CompressionMetadata.Chunk[chunkCount];
            for (int i = 0; i < chunkCount; i++)
                chunks[i] = CompressionMetadata.Chunk.serializer.deserialize(in, version);

            // compression params
            CompressionParams parameters = CompressionParams.serializer.deserialize(in, version);
            return CompressionInfo.newInstance(chunks, parameters);
        }

        public long serializedSize(CompressionInfo info, int version)
        {
            if (info == null)
                return TypeSizes.sizeof(-1);

            return TypeSizes.INT_SIZE + (long) info.chunkCount() * (TypeSizes.LONG_SIZE + TypeSizes.INT_SIZE)
                   + CompressionParams.serializer.serializedSize(info.parameters(), version);
        }
    }
}
