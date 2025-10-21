use crate::io::{
    AsyncInputFile, AsyncOutputFile, AsyncReadAndSeek, FileIO, InputFile, OutputFile, ReadAndSeek,
};
use async_trait::async_trait;
use std::fs::File;
use std::io::Write;
use std::sync::{Arc, OnceLock};
use tokio::fs::File as AsyncFile;
use tokio::io::AsyncWrite;

pub struct LocalInputFile {
    location: String,
    length: OnceLock<u64>,
}

impl LocalInputFile {
    pub fn new(location: impl AsRef<str>) -> Self {
        Self {
            location: location.as_ref().to_string(),
            length: OnceLock::new(),
        }
    }
}

impl InputFile for LocalInputFile {
    fn location(&self) -> &str {
        &self.location
    }

    fn length(&self) -> Result<u64, std::io::Error> {
        if let Some(len) = self.length.get().copied() {
            return Ok(len);
        }

        let len = std::fs::metadata(&self.location)?.len();
        let _ = self.length.set(len); // okay if concurrently initialized

        Ok(len)
    }

    fn new_stream(&self) -> Result<Box<dyn ReadAndSeek + Send>, std::io::Error> {
        Ok(Box::new(File::open(&self.location)?))
    }

    fn exists(&self) -> Result<bool, std::io::Error> {
        Ok(std::fs::metadata(&self.location)?.is_file())
    }
}

#[async_trait]
impl AsyncInputFile for LocalInputFile {
    fn location(&self) -> &str {
        &self.location
    }

    async fn length(&self) -> Result<u64, std::io::Error> {
        if let Some(len) = self.length.get().copied() {
            return Ok(len);
        }

        let len = std::fs::metadata(&self.location)?.len();
        let _ = self.length.set(len); // okay if concurrently initialized

        Ok(len)
    }

    async fn new_stream(&self) -> Result<Box<dyn AsyncReadAndSeek + Send + Unpin>, std::io::Error> {
        Ok(Box::new(AsyncFile::open(&self.location).await?))
    }

    async fn exists(&self) -> Result<bool, std::io::Error> {
        Ok(std::fs::metadata(&self.location)?.is_file())
    }
}

pub struct LocalOutputFile {
    location: String,
}

impl LocalOutputFile {
    pub fn new(location: impl AsRef<str>) -> Self {
        Self {
            location: location.as_ref().to_string(),
        }
    }
}

impl OutputFile for LocalOutputFile {
    fn location(&self) -> &str {
        &self.location
    }

    fn create(&self) -> Result<Box<dyn Write + Send>, std::io::Error> {
        Ok(Box::new(File::create_new(&self.location)?)) // error if exists
    }

    fn create_or_overwrite(&self) -> Result<Box<dyn Write + Send>, std::io::Error> {
        Ok(Box::new(File::create(&self.location)?)) // truncate if exists
    }

    fn to_input_file(&self) -> Box<dyn InputFile> {
        Box::new(LocalInputFile::new(&self.location))
    }

    fn to_async_input_file(&self) -> Box<dyn AsyncInputFile> {
        Box::new(LocalInputFile::new(&self.location))
    }
}

#[async_trait]
impl AsyncOutputFile for LocalOutputFile {
    fn location(&self) -> &str {
        &self.location
    }

    async fn create(&self) -> Result<Box<dyn AsyncWrite + Send + Unpin>, std::io::Error> {
        Ok(Box::new(AsyncFile::create_new(&self.location).await?)) // error if exists
    }

    async fn create_or_overwrite(
        &self,
    ) -> Result<Box<dyn AsyncWrite + Send + Unpin>, std::io::Error> {
        Ok(Box::new(AsyncFile::create(&self.location).await?)) // truncate if exists
    }

    fn to_input_file(&self) -> Box<dyn AsyncInputFile> {
        Box::new(LocalInputFile::new(&self.location))
    }
}

pub struct LocalFileIO {}

impl LocalFileIO {
    pub fn new() -> Arc<Self> {
        Arc::new(LocalFileIO {})
    }
}

impl FileIO for LocalFileIO {
    fn new_input_file(&self, location: &str) -> Box<dyn InputFile> {
        Box::new(LocalInputFile::new(location))
    }

    fn new_input_file_with_length(
        &self,
        location: &str,
        length_in_bytes: u64,
    ) -> Box<dyn InputFile> {
        Box::new(LocalInputFile {
            location: location.to_string(),
            length: OnceLock::from(length_in_bytes),
        })
    }

    fn new_output_file(&self, location: &str) -> Box<dyn OutputFile> {
        Box::new(LocalOutputFile::new(location))
    }

    fn new_async_input_file_with_length(
        &self,
        location: &str,
        length_in_bytes: u64,
    ) -> Box<dyn InputFile> {
        Box::new(LocalInputFile {
            location: location.to_string(),
            length: OnceLock::from(length_in_bytes),
        })
    }

    fn new_async_input_file(&self, location: &str) -> Box<dyn AsyncInputFile> {
        Box::new(LocalInputFile::new(location))
    }

    fn new_async_output_file(&self, location: &str) -> Box<dyn AsyncOutputFile> {
        Box::new(LocalOutputFile::new(location))
    }
}

impl Default for Box<dyn FileIO> {
    fn default() -> Self {
        Box::new(LocalFileIO {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::array::{Int64Array, RecordBatch, StringArray};
    use crate::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use crate::parquet::arrow::ArrowWriter;
    use crate::parquet::arrow::{AsyncArrowWriter, ParquetRecordBatchStreamBuilder};
    use crate::parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    #[test]
    fn test_local_file_io() -> Result<(), std::io::Error> {
        // type erase to trait object
        let file_io: Box<dyn FileIO> = Default::default();
        let temp = TempDir::new()?;

        let file_path = temp.path().join("local_file.text");
        let file_path_str = file_path.to_str().unwrap();
        let output_file = file_io.new_output_file(file_path_str);

        {
            let mut writer = output_file.create()?;
            writer.write_all(b"hello")?;
            writer.flush()?;
        }

        let input_file = file_io.new_input_file(file_path_str);
        assert!(input_file.exists()?);
        assert_eq!(input_file.length()?, 5);

        {
            let mut reader = input_file.new_stream()?;
            let mut content = String::new();
            reader.read_to_string(&mut content)?;
            assert_eq!(content, "hello");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_async_local_file_io() -> Result<(), std::io::Error> {
        // type erase to trait object
        let file_io: Box<dyn FileIO> = Default::default();
        let temp = TempDir::new()?;

        let file_path = temp.path().join("local_file.text");
        let file_path_str = file_path.to_str().unwrap();
        let output_file = file_io.new_async_output_file(file_path_str);

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("data", DataType::Utf8, false),
        ]));
        let ids = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let data = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, data]).unwrap();

        {
            let props = WriterProperties::builder().build();
            let mut writer = AsyncArrowWriter::try_new(
                output_file.create_or_overwrite().await?,
                schema,
                Some(props),
            )?;
            writer.write(&batch).await?;
            writer.close().await?;
        }

        let input = output_file.to_input_file();
        let mut reader = ParquetRecordBatchStreamBuilder::new(input.new_stream().await?)
            .await?
            .build()?;
        let row_group = reader.next_row_group().await?.unwrap();
        for next in row_group {
            assert_eq!(batch, next.unwrap());
        }

        Ok(())
    }

    #[test]
    fn test_local_file_io_parquet() -> Result<(), std::io::Error> {
        // type erase to trait object
        let file_io: Box<dyn FileIO> = Default::default();
        let temp = TempDir::new()?;

        let file_path = temp.path().join("local_file.text");
        let file_path_str = file_path.to_str().unwrap();
        let output_file = file_io.new_output_file(file_path_str);

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("data", DataType::Utf8, false),
        ]));
        let ids = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let data = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, data]).unwrap();

        {
            let props = WriterProperties::builder().build();
            let mut writer =
                ArrowWriter::try_new(output_file.create_or_overwrite()?, schema, Some(props))?;
            writer.write(&batch)?;
            writer.close()?;
        }

        let input = output_file.to_input_file();
        let reader = ParquetRecordBatchReaderBuilder::try_new(input)?.build()?;
        for next in reader {
            assert_eq!(batch, next.unwrap());
        }

        Ok(())
    }
}
