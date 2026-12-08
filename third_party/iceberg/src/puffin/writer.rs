// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;

use super::validate_puffin_compression;
use crate::compression::CompressionCodec;
use crate::io::{FileWrite, OutputFile};
use crate::puffin::blob::Blob;
use crate::puffin::metadata::{BlobMetadata, FileMetadata, Flag};
use crate::{Error, ErrorKind, Result};

/// Puffin writer
pub struct PuffinWriter {
    writer: Box<dyn FileWrite>,
    is_header_written: bool,
    num_bytes_written: u64,
    written_blobs_metadata: Vec<BlobMetadata>,
    properties: HashMap<String, String>,
    footer_compression_codec: CompressionCodec,
    flags: HashSet<Flag>,
    // A failed or cancelled streamed blob must never acquire a valid footer.
    incomplete_stream: bool,
    max_size: Option<u64>,
}

impl PuffinWriter {
    /// Returns a new Puffin writer
    pub async fn new(
        output_file: &OutputFile,
        properties: HashMap<String, String>,
        compress_footer: bool,
    ) -> Result<Self> {
        let mut flags = HashSet::<Flag>::new();
        let footer_compression_codec = if compress_footer {
            flags.insert(Flag::FooterPayloadCompressed);
            CompressionCodec::Lz4
        } else {
            CompressionCodec::None
        };

        Ok(Self {
            writer: output_file.writer().await?,
            is_header_written: false,
            num_bytes_written: 0,
            written_blobs_metadata: Vec::new(),
            properties,
            footer_compression_codec,
            flags,
            incomplete_stream: false,
            max_size: None,
        })
    }

    /// Limit the complete file, including its header and footer. Writes that
    /// would exceed this size fail before those bytes are submitted.
    pub fn with_max_size(mut self, max_size: u64) -> Self {
        self.max_size = Some(max_size);
        self
    }

    /// Adds blob to Puffin file
    pub async fn add(&mut self, blob: Blob, compression_codec: CompressionCodec) -> Result<()> {
        self.require_complete_stream()?;
        validate_puffin_compression(compression_codec)?;

        self.write_header_once().await?;

        let offset = self.num_bytes_written;
        let compressed_bytes: Bytes = compression_codec.compress(blob.data)?.into();
        let length = compressed_bytes.len().try_into()?;
        self.write(compressed_bytes).await?;
        self.written_blobs_metadata.push(BlobMetadata {
            r#type: blob.r#type,
            fields: blob.fields,
            snapshot_id: blob.snapshot_id,
            sequence_number: blob.sequence_number,
            offset,
            length,
            compression_codec,
            properties: blob.properties,
        });

        Ok(())
    }

    /// Location of the last completed blob within this statistics file.
    pub fn last_blob_range(&self) -> Option<(u64, u64)> {
        self.written_blobs_metadata.last().map(|b| (b.offset(), b.length()))
    }

    /// Write an already compressed blob without retaining its payload in memory.
    ///
    /// `blob.data` must be empty; the stream supplies exactly `compressed_length`
    /// bytes encoded with `compression_codec`. The caller is responsible for
    /// producing that encoding and bounding each chunk. Metadata is published
    /// only after the stream ends at the declared length. On an error or future
    /// cancellation this writer cannot be reused or closed with a valid footer.
    pub async fn add_compressed_stream<S>(
        &mut self,
        blob: Blob,
        compression_codec: CompressionCodec,
        compressed_length: u64,
        stream: S,
    ) -> Result<()>
    where
        S: futures::TryStream<Ok = Bytes, Error = Error>,
    {
        use futures::TryStreamExt;

        self.require_complete_stream()?;
        validate_puffin_compression(compression_codec)?;
        if !blob.data.is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "streamed Puffin blob must not also contain in-memory data",
            ));
        }
        self.incomplete_stream = true;
        self.write_header_once().await?;
        let offset = self.num_bytes_written;
        let mut length = 0u64;
        let stream = stream.into_stream();
        futures::pin_mut!(stream);
        while let Some(chunk) = stream.try_next().await? {
            length = length.checked_add(chunk.len() as u64).ok_or_else(|| {
                Error::new(ErrorKind::DataInvalid, "streamed Puffin length overflow")
            })?;
            if length > compressed_length {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "streamed Puffin blob exceeds declared length",
                ));
            }
            self.write(chunk).await?;
        }
        if length != compressed_length {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "streamed Puffin blob is shorter than declared length",
            ));
        }
        self.written_blobs_metadata.push(BlobMetadata {
            r#type: blob.r#type,
            fields: blob.fields,
            snapshot_id: blob.snapshot_id,
            sequence_number: blob.sequence_number,
            offset,
            length,
            compression_codec,
            properties: blob.properties,
        });
        self.incomplete_stream = false;
        Ok(())
    }

    fn require_complete_stream(&self) -> Result<()> {
        if self.incomplete_stream {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Puffin writer contains an incomplete streamed blob",
            ));
        }
        Ok(())
    }

    /// Finalizes the Puffin file
    pub async fn close(self) -> Result<()> {
        self.close_with_lengths().await.map(|_| ())
    }

    /// Close the object and return the committed file and footer lengths in bytes.
    pub async fn close_with_lengths(mut self) -> Result<(u64, u64)> {
        self.require_complete_stream()?;
        self.write_header_once().await?;
        let footer_start = self.num_bytes_written;
        self.write_footer().await?;
        self.writer.close().await?;
        Ok((
            self.num_bytes_written,
            self.num_bytes_written - footer_start,
        ))
    }

    async fn write(&mut self, bytes: Bytes) -> Result<()> {
        let next_length = self
            .num_bytes_written
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "Puffin file length overflow"))?;
        if self.max_size.is_some_and(|limit| next_length > limit) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Puffin file size limit exceeded",
            ));
        }
        self.writer.write(bytes).await?;
        self.num_bytes_written = next_length;
        Ok(())
    }

    async fn write_header_once(&mut self) -> Result<()> {
        if !self.is_header_written {
            let bytes = Bytes::copy_from_slice(&FileMetadata::MAGIC);
            self.write(bytes).await?;
            self.is_header_written = true;
        }
        Ok(())
    }

    fn footer_payload_bytes(&self) -> Result<Vec<u8>> {
        let file_metadata = FileMetadata {
            blobs: self.written_blobs_metadata.clone(),
            properties: self.properties.clone(),
        };
        let json = serde_json::to_string::<FileMetadata>(&file_metadata)?;
        self.footer_compression_codec.compress(json.into_bytes())
    }

    fn flags_bytes(&self) -> [u8; FileMetadata::FOOTER_STRUCT_FLAGS_LENGTH as usize] {
        let mut result = [0; FileMetadata::FOOTER_STRUCT_FLAGS_LENGTH as usize];
        for flag in &self.flags {
            let byte_idx: usize = flag.byte_idx().into();
            result[byte_idx] |= 0x1 << flag.bit_idx();
        }
        result
    }

    async fn write_footer(&mut self) -> Result<()> {
        let mut footer_payload_bytes = self.footer_payload_bytes()?;
        let footer_payload_bytes_length = u32::to_le_bytes(footer_payload_bytes.len().try_into()?);

        let mut footer_bytes = Vec::new();
        footer_bytes.extend(&FileMetadata::MAGIC);
        footer_bytes.append(&mut footer_payload_bytes);
        footer_bytes.extend(footer_payload_bytes_length);
        footer_bytes.extend(self.flags_bytes());
        footer_bytes.extend(&FileMetadata::MAGIC);

        self.write(footer_bytes.into()).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;

    use crate::compression::CompressionCodec;
    use crate::io::{FileIO, InputFile, OutputFile};
    use crate::puffin::blob::Blob;
    use crate::puffin::metadata::FileMetadata;
    use crate::puffin::reader::PuffinReader;
    use crate::puffin::test_utils::{
        blob_0, blob_1, empty_footer_payload, empty_footer_payload_bytes, file_properties,
        java_empty_uncompressed_input_file, java_uncompressed_metric_input_file,
        java_zstd_compressed_metric_input_file, uncompressed_metric_file_metadata,
        zstd_compressed_metric_file_metadata,
    };
    use crate::puffin::writer::PuffinWriter;
    use crate::{ErrorKind, Result};

    async fn write_puffin_file(
        temp_dir: &TempDir,
        blobs: Vec<(Blob, CompressionCodec)>,
        properties: HashMap<String, String>,
    ) -> Result<OutputFile> {
        let file_io = FileIO::new_with_fs();

        let path_buf = temp_dir.path().join("temp_puffin.bin");
        let temp_path = path_buf.to_str().unwrap();
        let output_file = file_io.new_output(temp_path)?;

        let mut writer = PuffinWriter::new(&output_file, properties, false).await?;
        for (blob, compression_codec) in blobs {
            writer.add(blob, compression_codec).await?;
        }
        let (length, footer_length) = writer.close_with_lengths().await?;
        let input = file_io.new_input(temp_path)?;
        assert_eq!(length, input.metadata().await?.size);
        assert_eq!(
            footer_length,
            PuffinReader::new(input).footer_size_in_bytes().await?
        );

        Ok(output_file)
    }

    async fn read_all_blobs_from_puffin_file(input_file: InputFile) -> Vec<Blob> {
        let puffin_reader = PuffinReader::new(input_file);
        let mut blobs = Vec::new();
        let blobs_metadata = puffin_reader.file_metadata().await.unwrap().clone().blobs;
        for blob_metadata in blobs_metadata {
            blobs.push(puffin_reader.blob(&blob_metadata).await.unwrap());
        }
        blobs
    }

    #[tokio::test]
    async fn catalog_extent_saves_one_read_and_stale_sizes_remain_safe() {
        let directory = TempDir::new().unwrap();
        let input = write_puffin_file(
            &directory,
            vec![(blob_0(), CompressionCodec::None)],
            HashMap::new(),
        )
        .await
        .unwrap()
        .to_input_file();
        let size = input.metadata().await.unwrap().size;
        let bytes = std::fs::read(input.location()).unwrap();
        let payload =
            u32::from_le_bytes(bytes[bytes.len() - 12..bytes.len() - 8].try_into().unwrap());
        let footer = u64::from(payload) + 16;
        let second = directory.path().join("second.puffin");
        std::fs::write(&second, bytes).unwrap();
        let cold_input = FileIO::new_with_fs()
            .new_input(second.to_str().unwrap())
            .unwrap();
        let (expected, full) =
            crate::io::read_observability::observe_reads(FileMetadata::read(&cold_input)).await;
        let expected = expected.unwrap();
        let (bound, reads) = crate::io::read_observability::observe_reads(
            FileMetadata::read_with_extent(&input, Some((size, footer))),
        )
        .await;
        assert_eq!(bound.unwrap(), expected);
        assert_eq!(reads.reads + 1, full.reads);
        assert_eq!(reads.footer + 4, full.footer);
        for extent in [
            (size + 1, footer),
            (size, footer - 1),
            (size, u64::MAX),
            (0, 0),
        ] {
            assert_eq!(
                FileMetadata::read_with_extent(&input, Some(extent))
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn adjacent_blob_must_match_its_committed_footer() {
        let directory = TempDir::new().unwrap();
        let first = blob_0();
        let last = blob_1();
        let expected = last.data().to_vec();
        let input = write_puffin_file(
            &directory,
            vec![
                (first, CompressionCodec::None),
                (last, CompressionCodec::None),
            ],
            HashMap::new(),
        )
        .await
        .unwrap()
        .to_input_file();
        let size = input.metadata().await.unwrap().size;
        let raw = std::fs::read(input.location()).unwrap();
        let footer = u64::from(u32::from_le_bytes(
            raw[raw.len() - 12..raw.len() - 8].try_into().unwrap(),
        )) + 16;
        let reader = PuffinReader::new(input)
            .with_file_extent(Some((size, footer)))
            .with_cache_bypass(true);
        let length = expected.len() as u64;
        let got = reader
            .bound_tail_blob(length, |_| true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.as_ref(), expected.as_slice());
        assert!(
            reader
                .bound_tail_blob(length, |_| false)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            reader
                .bound_tail_blob(length - 1, |_| true)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            reader
                .bound_tail_blob(u64::MAX, |_| true)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_write_uncompressed_empty_file() {
        let temp_dir = TempDir::new().unwrap();

        let input_file = write_puffin_file(&temp_dir, Vec::new(), HashMap::new())
            .await
            .unwrap()
            .to_input_file();

        assert_eq!(
            FileMetadata::read(&input_file).await.unwrap(),
            empty_footer_payload()
        );

        assert_eq!(
            input_file.read().await.unwrap().len(),
            FileMetadata::MAGIC_LENGTH as usize
                // no blobs since puffin file is empty
                + FileMetadata::MAGIC_LENGTH as usize
                + empty_footer_payload_bytes().len()
                + FileMetadata::FOOTER_STRUCT_LENGTH as usize
        )
    }

    fn blobs_with_compression(
        blobs: Vec<Blob>,
        compression_codec: CompressionCodec,
    ) -> Vec<(Blob, CompressionCodec)> {
        blobs
            .into_iter()
            .map(|blob| (blob, compression_codec))
            .collect()
    }

    #[tokio::test]
    async fn test_write_uncompressed_metric_data() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0(), blob_1()];
        let blobs_with_compression = blobs_with_compression(blobs.clone(), CompressionCodec::None);

        let input_file = write_puffin_file(&temp_dir, blobs_with_compression, file_properties())
            .await
            .unwrap()
            .to_input_file();

        assert_eq!(
            FileMetadata::read(&input_file).await.unwrap(),
            uncompressed_metric_file_metadata()
        );

        assert_eq!(read_all_blobs_from_puffin_file(input_file).await, blobs)
    }

    #[tokio::test]
    async fn test_write_zstd_compressed_metric_data() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0(), blob_1()];
        let blobs_with_compression =
            blobs_with_compression(blobs.clone(), CompressionCodec::zstd_default());

        let input_file = write_puffin_file(&temp_dir, blobs_with_compression, file_properties())
            .await
            .unwrap()
            .to_input_file();

        assert_eq!(
            FileMetadata::read(&input_file).await.unwrap(),
            zstd_compressed_metric_file_metadata()
        );

        assert_eq!(read_all_blobs_from_puffin_file(input_file).await, blobs)
    }

    #[tokio::test]
    async fn test_write_lz4_compressed_metric_data() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0(), blob_1()];
        let blobs_with_compression = blobs_with_compression(blobs.clone(), CompressionCodec::Lz4);

        assert_eq!(
            write_puffin_file(&temp_dir, blobs_with_compression, file_properties())
                .await
                .unwrap_err()
                .to_string(),
            "FeatureUnsupported => LZ4 compression is not supported currently"
        );
    }

    async fn get_file_as_byte_vec(input_file: InputFile) -> Vec<u8> {
        input_file.read().await.unwrap().to_vec()
    }

    async fn assert_files_are_bit_identical(actual: OutputFile, expected: InputFile) {
        let actual_bytes = get_file_as_byte_vec(actual.to_input_file()).await;
        let expected_bytes = get_file_as_byte_vec(expected).await;
        assert_eq!(actual_bytes, expected_bytes);
    }

    #[tokio::test]
    async fn test_uncompressed_empty_puffin_file_is_bit_identical_to_java_generated_file() {
        let temp_dir = TempDir::new().unwrap();

        assert_files_are_bit_identical(
            write_puffin_file(&temp_dir, Vec::new(), HashMap::new())
                .await
                .unwrap(),
            java_empty_uncompressed_input_file(),
        )
        .await
    }

    #[tokio::test]
    async fn test_uncompressed_metric_data_is_bit_identical_to_java_generated_file() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0(), blob_1()];
        let blobs_with_compression = blobs_with_compression(blobs, CompressionCodec::None);

        assert_files_are_bit_identical(
            write_puffin_file(&temp_dir, blobs_with_compression, file_properties())
                .await
                .unwrap(),
            java_uncompressed_metric_input_file(),
        )
        .await
    }

    #[tokio::test]
    async fn test_zstd_compressed_metric_data_is_bit_identical_to_java_generated_file() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0(), blob_1()];
        let blobs_with_compression =
            blobs_with_compression(blobs, CompressionCodec::zstd_default());

        assert_files_are_bit_identical(
            write_puffin_file(&temp_dir, blobs_with_compression, file_properties())
                .await
                .unwrap(),
            java_zstd_compressed_metric_input_file(),
        )
        .await
    }

    #[tokio::test]
    async fn test_gzip_compression_rejected() {
        let temp_dir = TempDir::new().unwrap();
        let blobs = vec![blob_0()];
        let blobs_with_compression =
            blobs_with_compression(blobs, CompressionCodec::gzip_default());

        let result = write_puffin_file(&temp_dir, blobs_with_compression, file_properties()).await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.to_string().contains("gzip"));
        assert!(
            err.to_string()
                .contains("is not supported for Puffin files")
        );
    }
}
