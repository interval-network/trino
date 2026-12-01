/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.parquet.cache;

import com.google.common.cache.Cache;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.parquet.metadata.ParquetMetadata;

import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Worker-local cache for decoded footers, which may include plaintext column statistics.
 */
public class DecodedMemoryParquetFooterCache
        implements ParquetFooterCache
{
    private final Cache<ParquetFooterCacheKey, Entry> cache;
    private final long maxSizeInBytes;

    public DecodedMemoryParquetFooterCache(DataSize maxSize)
    {
        requireNonNull(maxSize, "maxSize is null");
        this.maxSizeInBytes = maxSize.toBytes();
        this.cache = EvictableCacheBuilder.newBuilder()
                .maximumWeight(maxSizeInBytes)
                .weigher((ParquetFooterCacheKey _, Entry entry) -> toIntExact(entry.estimatedRetainedSize()))
                .build();
    }

    @Override
    public Optional<Slice> get(ParquetFooterCacheKey key)
    {
        return Optional.empty();
    }

    @Override
    public void put(ParquetFooterCacheKey key, Slice footerBytes) {}

    @Override
    public Optional<ParquetMetadata> getDecodedFooter(ParquetFooterCacheKey key)
    {
        Entry entry = cache.getIfPresent(key);
        if (entry == null) {
            return Optional.empty();
        }
        return Optional.of(entry.parquetMetadata());
    }

    @Override
    public void putDecodedFooter(ParquetFooterCacheKey key, ParquetMetadata parquetMetadata, long estimatedRetainedSize)
    {
        requireNonNull(parquetMetadata, "parquetMetadata is null");
        if (estimatedRetainedSize > maxSizeInBytes || estimatedRetainedSize > Integer.MAX_VALUE) {
            return;
        }
        try {
            // Do not replace a footer another split already decoded.
            cache.get(key, () -> new Entry(parquetMetadata, estimatedRetainedSize));
        }
        catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void invalidate(ParquetFooterCacheKey key)
    {
        cache.invalidate(key);
    }

    private record Entry(ParquetMetadata parquetMetadata, long estimatedRetainedSize)
    {
        private Entry
        {
            requireNonNull(parquetMetadata, "parquetMetadata is null");
            if (estimatedRetainedSize < 0) {
                throw new IllegalArgumentException("estimatedRetainedSize is negative");
            }
        }
    }
}
