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

import org.apache.parquet.format.EncryptionAlgorithm;
import org.apache.parquet.format.FileMetaData;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Decoded footer plus the exact crypto inputs used to create a split-local decryptor.
 * The Thrift file metadata is shared read-only: readers must not mutate it or its children.
 * Decrypted column metadata and Trino column metadata are built separately by the reader.
 */
public record DecodedParquetFooter(FileMetaData fileMetaData, Optional<EncryptionAlgorithm> encryptionAlgorithm, Optional<byte[]> keyMetadata)
{
    public DecodedParquetFooter
    {
        requireNonNull(fileMetaData, "fileMetaData is null");
        requireNonNull(encryptionAlgorithm, "encryptionAlgorithm is null");
        requireNonNull(keyMetadata, "keyMetadata is null");
        encryptionAlgorithm = encryptionAlgorithm.map(EncryptionAlgorithm::deepCopy);
        keyMetadata = keyMetadata.map(byte[]::clone);
    }

    @Override
    public Optional<EncryptionAlgorithm> encryptionAlgorithm()
    {
        // The algorithm contains mutable AAD byte arrays too.
        return encryptionAlgorithm.map(EncryptionAlgorithm::deepCopy);
    }

    @Override
    public Optional<byte[]> keyMetadata()
    {
        return keyMetadata.map(byte[]::clone);
    }
}
