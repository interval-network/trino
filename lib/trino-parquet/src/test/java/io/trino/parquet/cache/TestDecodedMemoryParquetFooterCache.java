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

import io.airlift.units.DataSize;
import org.apache.parquet.format.AesGcmV1;
import org.apache.parquet.format.EncryptionAlgorithm;
import org.apache.parquet.format.FileMetaData;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class TestDecodedMemoryParquetFooterCache
{
    @Test
    void testCryptoInputsAreDefensivelyCopied()
    {
        byte[] keyMetadata = {1, 2, 3};
        EncryptionAlgorithm algorithm = EncryptionAlgorithm.AES_GCM_V1(new AesGcmV1().setAad_file_unique(new byte[] {4, 5, 6}));
        DecodedParquetFooter footer = new DecodedParquetFooter(new FileMetaData(), Optional.of(algorithm), Optional.of(keyMetadata));
        keyMetadata[0] = 9;
        algorithm.getAES_GCM_V1().getAad_file_unique()[0] = 9;
        assertThat(footer.keyMetadata().orElseThrow()).containsExactly(1, 2, 3);
        assertThat(footer.encryptionAlgorithm().orElseThrow().getAES_GCM_V1().getAad_file_unique()).containsExactly(4, 5, 6);

        footer.keyMetadata().orElseThrow()[0] = 9;
        footer.encryptionAlgorithm().orElseThrow().getAES_GCM_V1().getAad_file_unique()[0] = 9;
        assertThat(footer.keyMetadata().orElseThrow()).containsExactly(1, 2, 3);
        assertThat(footer.encryptionAlgorithm().orElseThrow().getAES_GCM_V1().getAad_file_unique()).containsExactly(4, 5, 6);
    }

    @Test
    void testOversizedFooterIsNotCached()
    {
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("file:///data.parquet", 1);
        DecodedParquetFooter footer = new DecodedParquetFooter(new FileMetaData(), Optional.empty(), Optional.empty());
        DecodedMemoryParquetFooterCache cache = new DecodedMemoryParquetFooterCache(DataSize.ofBytes(16));
        cache.putDecodedFooter(key, footer, 17);
        assertThat(cache.getDecodedFooter(key)).isEmpty();
        cache.putDecodedFooter(key, footer, 16);
        assertThat(cache.getDecodedFooter(key)).containsSame(footer);
        cache.invalidate(key);
        assertThat(cache.getDecodedFooter(key)).isEmpty();

        // Allow the boundary entry to fit even with Guava's per-segment weight budgets.
        cache = new DecodedMemoryParquetFooterCache(DataSize.ofBytes(4L * Integer.MAX_VALUE));
        cache.putDecodedFooter(key, footer, (long) Integer.MAX_VALUE + 1);
        assertThat(cache.getDecodedFooter(key)).isEmpty();
        cache.putDecodedFooter(key, footer, Integer.MAX_VALUE);
        assertThat(cache.getDecodedFooter(key)).containsSame(footer);
    }
}
