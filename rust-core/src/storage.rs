use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tracing::info;

use crate::types::{MarketEvent, SignalSnapshot};

/// Batched Arrow/Parquet writer for `SignalSnapshot` rows.
pub struct ParquetSignalWriter {
    output_dir: PathBuf,
    symbol: String,
    batch_size: usize,
    buffer: Vec<SignalSnapshot>,
    part_idx: usize,
    schema: Arc<Schema>,
}

impl ParquetSignalWriter {
    pub fn new(output_dir: impl AsRef<Path>, symbol: impl Into<String>, batch_size: usize) -> Result<Self> {
        let output_dir = output_dir.as_ref().to_path_buf();
        fs::create_dir_all(&output_dir)?;

        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp_ms", DataType::Int64, false),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("best_bid", DataType::Float64, false),
            Field::new("best_ask", DataType::Float64, false),
            Field::new("best_bid_size", DataType::Float64, false),
            Field::new("best_ask_size", DataType::Float64, false),
            Field::new("mid_price", DataType::Float64, false),
            Field::new("micro_price", DataType::Float64, false),
            Field::new("spread_bps", DataType::Float64, false),
            Field::new("obi_l1", DataType::Float64, false),
            Field::new("obi_l5", DataType::Float64, false),
            Field::new("obi_l10", DataType::Float64, false),
            Field::new("ofi", DataType::Float64, false),
            Field::new("tfi", DataType::Float64, false),
            Field::new("vpin", DataType::Float64, false),
            Field::new("realized_vol_bps", DataType::Float64, false),
            Field::new("tick_to_signal_us", DataType::Float64, false),
        ]));

        Ok(Self {
            output_dir,
            symbol: symbol.into(),
            batch_size: batch_size.max(100),
            buffer: Vec::with_capacity(batch_size.max(100)),
            part_idx: 0,
            schema,
        })
    }

    pub fn push(&mut self, snap: SignalSnapshot) -> Result<()> {
        self.buffer.push(snap);
        if self.buffer.len() >= self.batch_size {
            self.flush()?;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let n = self.buffer.len();
        let file_name = format!("{}_signals_part{:04}.parquet", self.symbol, self.part_idx);
        let path = self.output_dir.join(file_name);

        let batch = RecordBatch::try_new(
            self.schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(self.buffer.iter().map(|s| s.timestamp_ms))),
                Arc::new(StringArray::from_iter_values(self.buffer.iter().map(|s| s.symbol.as_str()))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.best_bid))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.best_ask))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.best_bid_size))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.best_ask_size))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.mid_price))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.micro_price))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.spread_bps))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.obi_l1))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.obi_l5))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.obi_l10))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.ofi))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.tfi))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.vpin))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.realized_vol_bps))),
                Arc::new(Float64Array::from_iter_values(self.buffer.iter().map(|s| s.tick_to_signal_us))),
            ],
        )?;

        let file = File::create(&path)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(file, self.schema.clone(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;

        info!("Flushed {n} signal rows to {:?}", path);
        self.buffer.clear();
        self.part_idx += 1;
        Ok(())
    }
}

/// Optional NDJSON raw-tick recorder so live or synthetic feeds can be replayed deterministically.
pub struct NdjsonTickRecorder {
    writer: BufWriter<File>,
}

impl NdjsonTickRecorder {
    pub fn new(output_dir: impl AsRef<Path>, symbol: &str) -> Result<Self> {
        fs::create_dir_all(output_dir.as_ref())?;
        let path = output_dir.as_ref().join(format!("{symbol}_ticks.ndjson"));
        let file = OpenOptions::new().create(true).write(true).truncate(true).open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }

    pub fn record(&mut self, ev: &MarketEvent) -> Result<()> {
        serde_json::to_writer(&mut self.writer, ev)?;
        self.writer.write_all(b"\n")?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.writer.flush()?;
        Ok(())
    }
}
