use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite};

pub mod local;

/// [FileIO] is a minimal interface for reading and writing files. This avoids exposing operations
/// that are expensive or unreliable in object stores.
pub trait FileIO: Send + Sync {
    fn new_input_file(&self, location: &str) -> Box<dyn InputFile>;

    fn new_input_file_with_length(
        &self,
        location: &str,
        length_in_bytes: u64,
    ) -> Box<dyn InputFile>;

    fn new_output_file(&self, location: &str) -> Box<dyn OutputFile>;

    fn new_async_input_file_with_length(
        &self,
        location: &str,
        length_in_bytes: u64,
    ) -> Box<dyn InputFile>;

    fn new_async_input_file(&self, location: &str) -> Box<dyn AsyncInputFile>;

    fn new_async_output_file(&self, location: &str) -> Box<dyn AsyncOutputFile>;
}

/// Extension trait to automatically handle common inputs, like String
pub trait FileIOExt {
    fn new_input_file(&self, location: impl AsRef<str>) -> Box<dyn InputFile>;
    fn new_output_file(&self, location: impl AsRef<str>) -> Box<dyn OutputFile>;
}

impl FileIOExt for Box<dyn FileIO> {
    fn new_input_file(&self, location: impl AsRef<str>) -> Box<dyn InputFile> {
        FileIO::new_input_file(self.as_ref(), location.as_ref())
    }

    fn new_output_file(&self, location: impl AsRef<str>) -> Box<dyn OutputFile> {
        FileIO::new_output_file(self.as_ref(), location.as_ref())
    }
}

pub trait InputFile: Send + Sync {
    fn location(&self) -> &str;

    fn length(&self) -> Result<u64, std::io::Error>;

    fn new_stream(&self) -> Result<Box<dyn ReadAndSeek + Send>, std::io::Error>;

    fn exists(&self) -> Result<bool, std::io::Error>;
}

pub trait OutputFile: Send + Sync {
    fn location(&self) -> &str;

    fn create(&self) -> Result<Box<dyn Write + Send>, std::io::Error>;

    fn create_or_overwrite(&self) -> Result<Box<dyn Write + Send>, std::io::Error>;

    fn to_input_file(&self) -> Box<dyn InputFile>;

    fn to_async_input_file(&self) -> Box<dyn AsyncInputFile>;
}

#[async_trait]
pub trait AsyncInputFile: Send + Sync {
    fn location(&self) -> &str;

    async fn length(&self) -> Result<u64, std::io::Error>;

    async fn new_stream(&self) -> Result<Box<dyn AsyncReadAndSeek + Send + Unpin>, std::io::Error>;

    async fn exists(&self) -> Result<bool, std::io::Error>;
}

#[async_trait]
pub trait AsyncOutputFile: Send + Sync {
    fn location(&self) -> &str;

    async fn create(&self) -> Result<Box<dyn AsyncWrite + Send + Unpin>, std::io::Error>;

    async fn create_or_overwrite(
        &self,
    ) -> Result<Box<dyn AsyncWrite + Send + Unpin>, std::io::Error>;

    fn to_input_file(&self) -> Box<dyn AsyncInputFile>;
}

/// A marker trait to combine [Read] and [Seek] for [InputFile]
pub trait ReadAndSeek: Read + Seek {}

/// Default implementation of the marker trait so all Read + Sync implement it
impl<T: Read + Seek> ReadAndSeek for T {}

/// A marker trait to combine [AsyncRead] and [AsyncSeek] for [AsyncInputFile]
pub trait AsyncReadAndSeek: AsyncRead + AsyncSeek {}

/// Default implementation of the marker trait so all AsyncRead + AsyncSync implement it
impl<T: AsyncRead + AsyncSeek> AsyncReadAndSeek for T {}

/// [ChunkReader] is needed to read files using Parquet's non-async API.
///
/// [ChunkReader] is expected to return a new owned stream for each call to
/// [`ChunkReader::get_read`], so implementing it for dyn [InputFile] makes the most sense because
/// input files are used to create new, independent streams. However, the Arrow/Parquet library
/// implements the trait for streams like [File] instead. That implementation uses
/// [`File::try_clone`]. That approach mutates state across all cloned instances, but reuses the
/// underlying file handle. To reuse open streams, [FileIO] and [InputFile] implementations should
/// provide a wrapper that implements this instead of relying on this generic impl.
impl crate::parquet::file::reader::ChunkReader for Box<dyn InputFile> {
    type T = BufReader<Box<dyn ReadAndSeek + Send>>;

    fn get_read(&self, start: u64) -> crate::parquet::errors::Result<Self::T> {
        let mut new_stream = self.new_stream()?;
        new_stream.seek(SeekFrom::Start(start))?;
        Ok(BufReader::new(new_stream))
    }

    fn get_bytes(&self, start: u64, length: usize) -> crate::parquet::errors::Result<Bytes> {
        let reader = &mut self.get_read(start)?;
        let mut buffer = BytesMut::zeroed(length);
        reader.read_exact(buffer.as_mut())?;
        Ok(buffer.freeze())
    }
}

impl crate::parquet::file::reader::Length for Box<dyn InputFile> {
    fn len(&self) -> u64 {
        // match the behavior of impl Length for std::fs::File
        self.length().unwrap_or(0u64)
    }
}
