// writer.js — append-only, date-partitioned Parquet writer (the fact layer's write path).
//
// Guarantees (non-negotiable):
//   * Append-only: never mutates/overwrites an existing part file.
//   * Atomic: writes to a .tmp then renames, so a crash can't leave a torn file.
//   * Partitioned by dt=YYYY-MM-DD so time-range scans are cheap and appends never
//     contend across days.
//   * Batched: flushes on row-count OR time, to survive bursty firehose load.
//
// Stores raw transaction envelopes for Stage-0 (store raw, parse late).

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const parquet = require('parquetjs-lite');

// Schema for the raw_tx dataset. raw_json holds the full untouched payload.
const RAW_TX_SCHEMA = new parquet.ParquetSchema({
  sig:         { type: 'UTF8' },
  slot:        { type: 'INT64',  optional: true },
  block_ts:    { type: 'INT64',  optional: true },
  program:     { type: 'UTF8' },
  ingested_at: { type: 'UTF8' },
  raw_json:    { type: 'UTF8' },
});

class ParquetBatchWriter {
  constructor(baseDir, dataset, schema, { flushRows = 500, flushMs = 10000 } = {}) {
    this.dir = path.join(baseDir, dataset);
    this.schema = schema;
    this.flushRows = flushRows;
    this.flushMs = flushMs;
    this.buf = [];
    this.lastFlush = Date.now();
    this.flushing = Promise.resolve();
    fs.mkdirSync(this.dir, { recursive: true });
  }

  add(row) {
    this.buf.push(row);
    if (this.buf.length >= this.flushRows || Date.now() - this.lastFlush >= this.flushMs) {
      // chain flushes so we never run two writers concurrently on the same buffer
      this.flushing = this.flushing.then(() => this.flush());
    }
    return this.flushing;
  }

  async flush() {
    if (this.buf.length === 0) { this.lastFlush = Date.now(); return; }
    const rows = this.buf;
    this.buf = [];

    // group by partition date so a batch spanning midnight splits cleanly
    const byDt = new Map();
    for (const r of rows) {
      const dt = r._dt || new Date().toISOString().slice(0, 10);
      if (!byDt.has(dt)) byDt.set(dt, []);
      byDt.get(dt).push(r);
    }

    for (const [dt, group] of byDt) {
      const partDir = path.join(this.dir, `dt=${dt}`);
      fs.mkdirSync(partDir, { recursive: true });
      const id = crypto.randomBytes(4).toString('hex');
      const fname = `part-${Date.now()}-${id}.parquet`;
      const finalPath = path.join(partDir, fname);
      const tmpPath = finalPath + '.tmp';

      const w = await parquet.ParquetWriter.openFile(this.schema, tmpPath);
      for (const r of group) {
        const { _dt, ...clean } = r;
        await w.appendRow(clean);
      }
      await w.close();
      fs.renameSync(tmpPath, finalPath); // atomic publish
    }
    this.lastFlush = Date.now();
  }
}

module.exports = { ParquetBatchWriter, RAW_TX_SCHEMA };
