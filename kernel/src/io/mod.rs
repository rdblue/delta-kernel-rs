use async_trait::async_trait;
use std::io::{Read, Seek, Write};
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
