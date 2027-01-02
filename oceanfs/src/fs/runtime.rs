use crate::db::{self, now_secs, ChunkHash, Lineage};
use crate::import::INLINE_THRESHOLD;
use anyhow::Result;
use mysql::prelude::*;
use mysql::{Pool, PooledConn};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as FmtWrite;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::cache::{CachedInode, InodeMeta, LocalReadCache, SharedReadCache};
use super::persist::{
    assemble_inline_bytes, persist_dirty_file, persist_dirty_file_with_meta,
    populate_inline_dirty_chunks,
};

#[derive(Clone, Debug)]
pub struct DirtyFile {
    pub meta: InodeMeta,
    pub base_manifest: Vec<ChunkHash>,
    pub dirty_chunks: HashMap<u32, Vec<u8>>,
    pub pending_replaced_hashes: Vec<ChunkHash>,
    pub dirty: bool,
    pub open_handles: usize,
}

pub type DirtyMap = Arc<Mutex<HashMap<u64, DirtyFile>>>;

/// Write-behind metadata overlay for un-flushed dentries and metadata-only inodes.
/// Flushed atomically in `BranchRuntime::flush_all()` via a single SQL transaction.
#[derive(Default)]
pub struct PendingMeta {
    /// Latest `(seq, ino, file_type)` for `(parent_ino, name)`. `ino == 0` is a tombstone.
    pub dentries: HashMap<(u64, Vec<u8>), (u64, u64, i8)>,
    /// Ordered log of `(parent_ino, name, seq, ino, file_type)` preserving every update
    /// (e.g. delete + recreate of the same name before flush).
    pub dentry_log: Vec<(u64, Vec<u8>, u64, u64, i8)>,
    /// Latest `(seq, meta, uncompressed_inline_data)` per `ino`.
    pub inodes: HashMap<u64, (u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    /// Directories whose child set has pending changes in `dentries`.
    pub dirty_dirs: HashSet<u64>,
    /// Directories created in `pending_meta` that have never been persisted to DB yet.
    pub created_dirs: HashSet<u64>,
    /// Batch currently being flushed to OceanSeek by `flush_all()`. Kept visible to
    /// concurrent FUSE readers until `record_flushed_meta()` publishes it into
    /// `SharedReadCache`, preventing transient `ENOENT` or `local_cache` poisoning.
    pub in_flight: Option<Arc<PendingMetaBatch>>,
}

#[derive(Clone)]
pub struct PendingMetaBatch {
    pub dentries: HashMap<(u64, Vec<u8>), (u64, u64, i8)>,
    pub dentry_log: Vec<(u64, Vec<u8>, u64, u64, i8)>,
    pub inodes: HashMap<u64, (u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    pub dirty_dirs: HashSet<u64>,
    pub created_dirs: HashSet<u64>,
}

impl PendingMeta {
    pub fn record_dentry(&mut self, parent_ino: u64, name: Vec<u8>, seq: u64, ino: u64, ft: i8) {
        self.dentries.insert((parent_ino, name.clone()), (seq, ino, ft));
        self.dentry_log.push((parent_ino, name, seq, ino, ft));
        self.dirty_dirs.insert(parent_ino);
    }

    pub fn record_inode(
        &mut self,
        seq: u64,
        meta: InodeMeta,
        inline_data: Option<Arc<Vec<u8>>>,
    ) {
        self.inodes.insert(meta.ino, (seq, meta, inline_data));
    }

    pub fn is_empty(&self) -> bool {
        self.dentry_log.is_empty() && self.inodes.is_empty()
    }

    pub fn has_pending_or_in_flight(&self) -> bool {
        !self.is_empty() || self.in_flight.is_some()
    }

    pub fn lookup_dentry(&self, parent_ino: u64, name: &[u8]) -> Option<Option<(u64, i8)>> {
        if let Some(&(_, ino, ft)) = self.dentries.get(&(parent_ino, name.to_vec())) {
            return Some(if ino == 0 { None } else { Some((ino, ft)) });
        }
        if let Some(ref f) = self.in_flight {
            if let Some(&(_, ino, ft)) = f.dentries.get(&(parent_ino, name.to_vec())) {
                return Some(if ino == 0 { None } else { Some((ino, ft)) });
            }
            if f.created_dirs.contains(&parent_ino) {
                return Some(None);
            }
        }
        if self.created_dirs.contains(&parent_ino) {
            return Some(None);
        }
        None
    }

    pub fn lookup_inode(&self, ino: u64) -> Option<(u64, InodeMeta, Option<Arc<Vec<u8>>>)> {
        if let Some(v) = self.inodes.get(&ino) {
            return Some(v.clone());
        }
        self.in_flight
            .as_ref()
            .and_then(|f| f.inodes.get(&ino).cloned())
    }

    pub fn dir_overlay(&self, dir_ino: u64) -> Option<(bool, Vec<(Vec<u8>, u64, i8)>)> {
        let in_flight_created = self
            .in_flight
            .as_ref()
            .is_some_and(|f| f.created_dirs.contains(&dir_ino));
        let in_flight_dirty = self
            .in_flight
            .as_ref()
            .is_some_and(|f| f.dirty_dirs.contains(&dir_ino));
        let is_created = self.created_dirs.contains(&dir_ino) || in_flight_created;
        let is_dirty = self.dirty_dirs.contains(&dir_ino) || in_flight_dirty;
        if !is_created && !is_dirty {
            return None;
        }
        let mut merged: HashMap<Vec<u8>, (u64, i8)> = HashMap::new();
        if let Some(ref f) = self.in_flight {
            if in_flight_dirty || in_flight_created {
                for ((p, name), &(_, ino, ft)) in &f.dentries {
                    if *p == dir_ino {
                        merged.insert(name.clone(), (ino, ft));
                    }
                }
            }
        }
        if self.dirty_dirs.contains(&dir_ino) || self.created_dirs.contains(&dir_ino) {
            for ((p, name), &(_, ino, ft)) in &self.dentries {
                if *p == dir_ino {
                    merged.insert(name.clone(), (ino, ft));
                }
            }
        }
        let ov = merged
            .into_iter()
            .map(|(name, (ino, ft))| (name, ino, ft))
            .collect();
        Some((is_created, ov))
    }

    pub fn should_auto_flush(&self) -> bool {
        self.dentry_log.len() >= 1024 || self.inodes.len() >= 1024
    }

    pub fn take_batch(&mut self) -> PendingMetaBatch {
        PendingMetaBatch {
            dentries: std::mem::take(&mut self.dentries),
            dentry_log: std::mem::take(&mut self.dentry_log),
            inodes: std::mem::take(&mut self.inodes),
            dirty_dirs: std::mem::take(&mut self.dirty_dirs),
            created_dirs: std::mem::take(&mut self.created_dirs),
        }
    }

    pub fn restore_batch(&mut self, batch: PendingMetaBatch) {
        // Re-insert older drained entries only where no newer write superseded them.
        for (k, v) in batch.dentries {
            self.dentries.entry(k).or_insert(v);
        }
        let mut combined = batch.dentry_log;
        combined.append(&mut self.dentry_log);
        self.dentry_log = combined;
        for (ino, v) in batch.inodes {
            match self.inodes.get(&ino) {
                Some((cur_seq, _, _)) if *cur_seq >= v.0 => {}
                _ => {
                    self.inodes.insert(ino, v);
                }
            }
        }
        self.dirty_dirs.extend(batch.dirty_dirs);
        self.created_dirs.extend(batch.created_dirs);
    }
}

type PreparedInode<'a> = (u64, u64, &'a InodeMeta, Option<Vec<u8>>, Option<Arc<Vec<u8>>>);

fn prepare_pending_inodes<'a>(
    batch: &'a PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
) -> Vec<PreparedInode<'a>> {
    let mut inodes_to_insert: Vec<PreparedInode<'a>> = Vec::with_capacity(batch.inodes.len());
    for (&ino, (seq, meta, inline_data)) in &batch.inodes {
        if let Some(&fseq) = flushed_dirty_seqs.get(&ino) {
            if *seq <= fseq {
                continue;
            }
        }
        let encoded = if meta.file_type == 2 && meta.blob_id == 0 {
            inline_data.as_deref().map(|v| {
                if v.is_empty() {
                    Vec::new()
                } else {
                    db::compress_payload(v)
                }
            })
        } else {
            inline_data.as_deref().cloned()
        };
        inodes_to_insert.push((ino, *seq, meta, encoded, inline_data.clone()));
    }
    inodes_to_insert.sort_unstable_by_key(|(_, seq, _, _, _)| *seq);
    inodes_to_insert
}

fn to_cached_inodes(inodes: Vec<PreparedInode<'_>>) -> Vec<(u64, u64, CachedInode)> {
    inodes
        .into_iter()
        .map(|(ino, seq, meta, _, inline_data)| {
            (
                ino,
                seq,
                CachedInode {
                    meta: meta.clone(),
                    inline_data,
                },
            )
        })
        .collect()
}

fn append_inodes_sql(sql: &mut String, branch_id: u64, chunk: &[PreparedInode<'_>]) {
    sql.push_str(db::INODES_INSERT_PREFIX);
    for (i, (ino, seq, meta, encoded, _)) in chunk.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        let _ = write!(
            sql,
            "({},{},{},{},{},{},{},{},{},{},{},{},{},{},",
            branch_id,
            *ino,
            *seq,
            meta.parent_ino,
            meta.file_type,
            meta.mode,
            meta.uid,
            meta.gid,
            meta.size,
            meta.atime,
            meta.mtime,
            meta.ctime,
            meta.nlink,
            meta.blob_id,
        );
        match encoded {
            Some(bytes) => db::append_hex_bytes(sql, bytes),
            None => sql.push_str("NULL"),
        }
        sql.push(')');
    }
}

fn append_dentries_sql(sql: &mut String, branch_id: u64, chunk: &[(u64, Vec<u8>, u64, u64, i8)]) {
    sql.push_str(db::DENTRIES_INSERT_PREFIX);
    for (i, (parent_ino, name, seq, ino, ft)) in chunk.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        let _ = write!(sql, "({},{},", branch_id, *parent_ino);
        db::append_hex_bytes(sql, name);
        let _ = write!(sql, ",{},{},{})", *seq, *ino, *ft);
    }
}

fn exec_pending_meta_stmts(
    conn: &mut PooledConn,
    branch_id: u64,
    inodes_to_insert: &[PreparedInode<'_>],
    dentry_log: &[(u64, Vec<u8>, u64, u64, i8)],
    hseq: u64,
    nino: u64,
) -> Result<()> {
    for chunk in inodes_to_insert.chunks(256) {
        let mut sql = String::with_capacity(192 + chunk.len() * 128);
        append_inodes_sql(&mut sql, branch_id, chunk);
        conn.query_drop(&sql)?;
    }
    for chunk in dentry_log.chunks(512) {
        let mut sql = String::with_capacity(128 + chunk.len() * 64);
        append_dentries_sql(&mut sql, branch_id, chunk);
        conn.query_drop(&sql)?;
    }
    db::update_branch_head(conn, branch_id, hseq, nino)?;
    Ok(())
}

pub(super) fn write_pending_meta_in_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    batch: &PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
    hseq: u64,
    nino: u64,
) -> Result<Vec<(u64, u64, CachedInode)>> {
    let inodes_to_insert = prepare_pending_inodes(batch, flushed_dirty_seqs);
    exec_pending_meta_stmts(
        conn,
        branch_id,
        &inodes_to_insert,
        &batch.dentry_log,
        hseq,
        nino,
    )?;
    Ok(to_cached_inodes(inodes_to_insert))
}

pub(super) fn flush_pending_meta_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    batch: &PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
    hseq: u64,
    nino: u64,
) -> Result<Vec<(u64, u64, CachedInode)>> {
    let inodes_to_insert = prepare_pending_inodes(batch, flushed_dirty_seqs);
    let total_inline_bytes: usize = inodes_to_insert
        .iter()
        .map(|(_, _, _, enc, _)| enc.as_deref().map_or(0, |v| v.len()))
        .sum();
    let use_single_rtt = inodes_to_insert.len() <= 256
        && batch.dentry_log.len() <= 512
        && total_inline_bytes <= 256 * 1024;

    if use_single_rtt {
        let dentry_name_bytes: usize = batch.dentry_log.iter().map(|(_, n, _, _, _)| n.len()).sum();
        let mut sql = String::with_capacity(
            256 + inodes_to_insert.len() * 96
                + total_inline_bytes * 2
                + batch.dentry_log.len() * 48
                + dentry_name_bytes * 2,
        );
        sql.push_str("START TRANSACTION");
        if !inodes_to_insert.is_empty() {
            sql.push(';');
            append_inodes_sql(&mut sql, branch_id, &inodes_to_insert);
        }
        if !batch.dentry_log.is_empty() {
            sql.push(';');
            append_dentries_sql(&mut sql, branch_id, &batch.dentry_log);
        }
        let _ = write!(
            sql,
            ";UPDATE branches SET head_seq = {}, next_ino = {} WHERE branch_id = {};COMMIT",
            hseq, nino, branch_id
        );
        db::exec_multi_tx(conn, &sql)?;
        return Ok(to_cached_inodes(inodes_to_insert));
    }

    conn.query_drop("START TRANSACTION")?;
    match exec_pending_meta_stmts(
        conn,
        branch_id,
        &inodes_to_insert,
        &batch.dentry_log,
        hseq,
        nino,
    ) {
        Ok(()) => {
            conn.query_drop("COMMIT")?;
            Ok(to_cached_inodes(inodes_to_insert))
        }
        Err(e) => {
            let _ = conn.query_drop("ROLLBACK");
            Err(e)
        }
    }
}

#[derive(Default)]
pub struct OpenFiles {
    pub counts: HashMap<u64, usize>,
    pub unlinked_pending_gc: HashSet<u64>,
}

impl OpenFiles {
    pub fn inc(&mut self, ino: u64) {
        *self.counts.entry(ino).or_insert(0) += 1;
    }

    /// Decrement open handle count for `ino`. Returns `true` if the last handle
    /// closed and the inode was previously unlinked while open (eligible for GC).
    pub fn dec(&mut self, ino: u64) -> bool {
        let closed_last = match self.counts.get_mut(&ino) {
            Some(c) if *c > 1 => {
                *c -= 1;
                false
            }
            Some(_) => {
                self.counts.remove(&ino);
                true
            }
            None => true,
        };
        closed_last && self.unlinked_pending_gc.remove(&ino)
    }

    pub fn count(&self, ino: u64) -> usize {
        self.counts.get(&ino).copied().unwrap_or(0)
    }
}

#[derive(Clone)]
pub struct BranchRuntime {
    pub pool: Pool,
    pub branch_id: u64,
    pub lineage: Lineage,
    pub head_seq: Arc<AtomicU64>,
    pub persisted_head_seq: Arc<AtomicU64>,
    pub next_ino: Arc<AtomicU64>,
    pub persisted_next_ino: Arc<AtomicU64>,
    pub has_local_writes: Arc<AtomicBool>,
    pub dirty: DirtyMap,
    pub open_files: Arc<Mutex<OpenFiles>>,
    pub pending_meta: Arc<Mutex<PendingMeta>>,
    pub flush_lock: Arc<Mutex<()>>,
    pub shared_cache: Arc<SharedReadCache>,
    pub local_cache: Arc<LocalReadCache>,
    pub cold_preloaded: Arc<AtomicBool>,
    pub counters_recovered: Arc<AtomicBool>,
    pub recover_lock: Arc<Mutex<()>>,
}

impl BranchRuntime {
    pub fn ensure_counters_recovered(&self) -> Result<()> {
        if self.counters_recovered.load(Ordering::Acquire) {
            return Ok(());
        }
        let _g = self
            .recover_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("recover_lock poisoned"))?;
        if self.counters_recovered.load(Ordering::Acquire) {
            return Ok(());
        }
        let cur_hseq = self.head_seq.load(Ordering::Acquire);
        let cur_nino = self.next_ino.load(Ordering::Acquire);
        let mut opt_conn: Option<PooledConn> = None;
        let (hseq, nino) =
            db::with_pooled_conn_retry(&self.pool, &mut opt_conn, 5, |conn| {
                db::recover_branch_counters_raw(conn, self.branch_id, cur_hseq, cur_nino)
            })?;
        self.head_seq.fetch_max(hseq, Ordering::SeqCst);
        self.persisted_head_seq.fetch_max(hseq, Ordering::SeqCst);
        self.next_ino.fetch_max(nino, Ordering::SeqCst);
        self.persisted_next_ino.fetch_max(nino, Ordering::SeqCst);
        self.counters_recovered.store(true, Ordering::Release);
        Ok(())
    }

    pub fn alloc_seq(&self) -> u64 {
        let _ = self.ensure_counters_recovered();
        self.has_local_writes.store(true, Ordering::SeqCst);
        self.head_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn alloc_ino(&self) -> u64 {
        let _ = self.ensure_counters_recovered();
        self.next_ino.fetch_add(1, Ordering::SeqCst)
    }

    /// Remove any older buffered `pending_meta.inodes` entry for `ino` once a newer
    /// version (`persisted_seq`) has been written directly to OceanSeek, so
    /// `fetch_inode` / `fetch_inode_cached` cannot return stale metadata.
    pub fn clear_stale_pending_inode(&self, ino: u64, persisted_seq: u64) {
        if let Ok(mut pm) = self.pending_meta.lock() {
            if let Some((cur_seq, _, _)) = pm.inodes.get(&ino) {
                if *cur_seq < persisted_seq {
                    pm.inodes.remove(&ino);
                }
            }
        }
    }

    fn take_pending_batch(
        &self,
        inline_dirty_rows: &mut Vec<(u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    ) -> Result<Option<Arc<PendingMetaBatch>>> {
        let mut pm = self
            .pending_meta
            .lock()
            .map_err(|_| anyhow::anyhow!("pending_meta lock poisoned"))?;
        if pm.is_empty() && inline_dirty_rows.is_empty() {
            return Ok(None);
        }
        let mut batch = pm.take_batch();
        for (seq, meta, inline_data) in inline_dirty_rows.drain(..) {
            let ino = meta.ino;
            match batch.inodes.get(&ino) {
                Some((cur_seq, _, _)) if *cur_seq >= seq => {}
                _ => {
                    batch.inodes.insert(ino, (seq, meta, inline_data));
                }
            }
        }
        let arc = Arc::new(batch);
        pm.in_flight = Some(Arc::clone(&arc));
        Ok(Some(arc))
    }

    fn clear_in_flight(&self) {
        if let Ok(mut pm) = self.pending_meta.lock() {
            pm.in_flight = None;
        }
    }

    fn restore_in_flight(&self, batch: Arc<PendingMetaBatch>) {
        if let Ok(mut pm) = self.pending_meta.lock() {
            pm.in_flight = None;
            let owned = Arc::try_unwrap(batch).unwrap_or_else(|a| (*a).clone());
            pm.restore_batch(owned);
        }
    }

    fn record_flushed_meta(
        &self,
        flushed_inodes: Vec<(u64, u64, CachedInode)>,
        dentry_log: &[(u64, Vec<u8>, u64, u64, i8)],
        hseq: u64,
        nino: u64,
    ) {
        for (ino, seq, cached) in flushed_inodes {
            self.shared_cache
                .record_inode(self.branch_id, ino, seq, cached);
        }
        for (parent_ino, name, seq, ino, ft) in dentry_log {
            self.shared_cache.record_dentry(
                self.branch_id,
                *parent_ino,
                name.clone(),
                *seq,
                *ino,
                *ft,
            );
        }
        self.clear_in_flight();
        self.persisted_head_seq.store(hseq, Ordering::SeqCst);
        self.persisted_next_ino.store(nino, Ordering::SeqCst);
    }

    pub fn flush_all(&self) -> Result<(u64, u64)> {
        let _flush_guard = self
            .flush_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("flush_lock poisoned"))?;
        let mut conn: Option<PooledConn> = None;
        let mut flushed_dirty_seqs: HashMap<u64, u64> = HashMap::new();
        let mut inline_dirty_rows: Vec<(u64, InodeMeta, Option<Arc<Vec<u8>>>)> = Vec::new();
        let mut folded_batch: Option<Arc<PendingMetaBatch>> = None;
        let mut folded_meta_committed = false;
        let now = now_secs();
        {
            let mut guard = self
                .dirty
                .lock()
                .map_err(|_| anyhow::anyhow!("dirty lock poisoned"))?;
            let mut inline_inos: Vec<u64> = Vec::new();
            let mut non_inline_inos: Vec<u64> = Vec::new();
            for (&ino, df) in guard.iter() {
                if df.dirty {
                    let file_size = df.meta.size as usize;
                    if file_size <= INLINE_THRESHOLD
                        && df.base_manifest.is_empty()
                        && df.pending_replaced_hashes.is_empty()
                    {
                        inline_inos.push(ino);
                    } else {
                        non_inline_inos.push(ino);
                    }
                }
            }
            // Persist all non-final chunked files before draining inline dirty files so an
            // early DB error leaves inline files marked `dirty = true` for the next flush.
            let last_non_inline = non_inline_inos.pop();
            for ino in non_inline_inos {
                let Some(df) = guard.get_mut(&ino) else {
                    continue;
                };
                let seq = self.alloc_seq();
                db::with_pooled_conn_retry(&self.pool, &mut conn, 5, |c| {
                    persist_dirty_file(c, self.branch_id, seq, df, &self.shared_cache)
                })?;
                self.clear_stale_pending_inode(ino, seq);
                flushed_dirty_seqs.insert(ino, seq);
                self.local_cache.invalidate_inode(ino);
            }
            for &ino in &inline_inos {
                let Some(df) = guard.get_mut(&ino) else {
                    continue;
                };
                let inline_buf = assemble_inline_bytes(None, &self.shared_cache, df)?;
                df.meta.blob_id = 0;
                df.meta.ctime = now;
                let seq = self.alloc_seq();
                let arc = Arc::new(inline_buf);
                inline_dirty_rows.push((seq, df.meta.clone(), Some(arc.clone())));
                populate_inline_dirty_chunks(&mut df.dirty_chunks, arc.as_slice());
            }
            for ino in inline_inos {
                if let Some(df) = guard.get_mut(&ino) {
                    df.dirty = false;
                }
                self.local_cache.invalidate_inode(ino);
            }
            if let Some(ino) = last_non_inline {
                if let Some(df) = guard.get_mut(&ino) {
                    let seq = self.alloc_seq();
                    // Coalesce pending_meta + inline dirty rows into the last chunked file's tx
                    // to avoid a 2nd sequential Raft commit on fsync/fork/unmount.
                    if let Some(batch) = self.take_pending_batch(&mut inline_dirty_rows)? {
                        flushed_dirty_seqs.insert(ino, seq);
                        let hseq = self.head_seq.load(Ordering::SeqCst);
                        let nino = self.next_ino.load(Ordering::SeqCst);
                        match db::with_pooled_conn_retry(&self.pool, &mut conn, 5, |c| {
                            persist_dirty_file_with_meta(
                                c,
                                self.branch_id,
                                seq,
                                df,
                                &self.shared_cache,
                                Some((&batch, &flushed_dirty_seqs, hseq, nino)),
                            )
                        }) {
                            Ok(Some(flushed_inodes)) => {
                                self.local_cache.invalidate_inode(ino);
                                self.record_flushed_meta(
                                    flushed_inodes,
                                    &batch.dentry_log,
                                    hseq,
                                    nino,
                                );
                                folded_meta_committed = true;
                            }
                            Ok(None) => {
                                self.local_cache.invalidate_inode(ino);
                                folded_batch = Some(batch);
                            }
                            Err(e) => {
                                self.restore_in_flight(batch);
                                return Err(e);
                            }
                        }
                    } else {
                        db::with_pooled_conn_retry(&self.pool, &mut conn, 5, |c| {
                            persist_dirty_file(c, self.branch_id, seq, df, &self.shared_cache)
                        })?;
                        self.clear_stale_pending_inode(ino, seq);
                        flushed_dirty_seqs.insert(ino, seq);
                        self.local_cache.invalidate_inode(ino);
                    }
                }
            }
            // Install in_flight overlay for inline_dirty_rows before dropping `dirty` lock
            // and removing closed clean entries, so concurrent readers never hit a gap.
            if !folded_meta_committed && folded_batch.is_none() && !inline_dirty_rows.is_empty() {
                folded_batch = self.take_pending_batch(&mut inline_dirty_rows)?;
            }
            guard.retain(|_, df| df.dirty || df.open_handles > 0);
        }

        let batch = if folded_meta_committed {
            None
        } else if let Some(b) = folded_batch {
            Some(b)
        } else {
            self.take_pending_batch(&mut inline_dirty_rows)?
        };

        let hseq = self.head_seq.load(Ordering::SeqCst);
        let nino = self.next_ino.load(Ordering::SeqCst);

        if let Some(batch) = batch {
            match db::with_pooled_conn_retry(&self.pool, &mut conn, 5, |c| {
                flush_pending_meta_tx(c, self.branch_id, &batch, &flushed_dirty_seqs, hseq, nino)
            }) {
                Ok(flushed_inodes) => {
                    self.record_flushed_meta(flushed_inodes, &batch.dentry_log, hseq, nino);
                }
                Err(e) => {
                    self.restore_in_flight(batch);
                    return Err(e);
                }
            }
        } else if hseq != self.persisted_head_seq.load(Ordering::SeqCst)
            || nino != self.persisted_next_ino.load(Ordering::SeqCst)
        {
            db::with_pooled_conn_retry(&self.pool, &mut conn, 5, |c| {
                db::update_branch_head(c, self.branch_id, hseq, nino)
            })?;
            self.persisted_head_seq.store(hseq, Ordering::SeqCst);
            self.persisted_next_ino.store(nino, Ordering::SeqCst);
        }
        Ok((hseq, nino))
    }

    pub fn maybe_flush_pending(&self) -> Result<()> {
        let should = self
            .pending_meta
            .lock()
            .map(|pm| pm.should_auto_flush())
            .unwrap_or(false);
        if should {
            self.flush_all()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta(ino: u64, size: u64) -> InodeMeta {
        InodeMeta {
            ino,
            parent_ino: 1,
            file_type: 2,
            mode: 0o644,
            uid: 0,
            gid: 0,
            size,
            atime: 0,
            mtime: 0,
            ctime: 0,
            nlink: 1,
            blob_id: 0,
        }
    }

    #[test]
    fn pending_meta_in_flight_overlay_preserves_visibility_and_precedence() {
        let mut pm = PendingMeta::default();
        pm.created_dirs.insert(10);
        pm.record_dentry(10, b"a.txt".to_vec(), 2, 11, 2);
        pm.record_inode(2, sample_meta(11, 100), Some(Arc::new(vec![1u8; 4])));

        // Move active batch into in_flight (simulating flush_all DB commit window)
        let batch = Arc::new(pm.take_batch());
        pm.in_flight = Some(Arc::clone(&batch));
        assert!(pm.is_empty());
        assert!(pm.has_pending_or_in_flight());

        // Concurrent readers still see in_flight dentry, inode, created_dir, and dir_overlay
        assert_eq!(pm.lookup_dentry(10, b"a.txt"), Some(Some((11, 2))));
        assert_eq!(pm.lookup_dentry(10, b"missing"), Some(None));
        assert_eq!(pm.lookup_inode(11).unwrap().1.size, 100);
        let (is_created, ov) = pm.dir_overlay(10).unwrap();
        assert!(is_created);
        assert_eq!(ov, vec![(b"a.txt".to_vec(), 11, 2)]);

        // Newer mutations recorded while flush is in flight shadow in_flight entries
        pm.record_dentry(10, b"a.txt".to_vec(), 3, 0, 0);
        pm.record_dentry(10, b"b.txt".to_vec(), 4, 12, 2);
        pm.record_inode(3, sample_meta(11, 200), Some(Arc::new(vec![2u8; 4])));
        assert_eq!(pm.lookup_dentry(10, b"a.txt"), Some(None));
        assert_eq!(pm.lookup_dentry(10, b"b.txt"), Some(Some((12, 2))));
        assert_eq!(pm.lookup_inode(11).unwrap().1.size, 200);
        let (is_created2, mut ov2) = pm.dir_overlay(10).unwrap();
        assert!(is_created2);
        ov2.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(ov2, vec![(b"a.txt".to_vec(), 0, 0), (b"b.txt".to_vec(), 12, 2)]);
    }

    #[test]
    fn pending_meta_hardlink_dentries_and_nlink_updates() {
        let mut pm = PendingMeta::default();
        let mut meta = sample_meta(42, 128);
        meta.nlink = 2;
        pm.record_dentry(1, b"orig.txt".to_vec(), 2, 42, 2);
        pm.record_dentry(1, b"link.txt".to_vec(), 3, 42, 2);
        pm.record_inode(3, meta.clone(), Some(Arc::new(vec![b'x'; 8])));

        assert_eq!(pm.lookup_dentry(1, b"orig.txt"), Some(Some((42, 2))));
        assert_eq!(pm.lookup_dentry(1, b"link.txt"), Some(Some((42, 2))));
        let (seq, looked_up, inline) = pm.lookup_inode(42).unwrap();
        assert_eq!(seq, 3);
        assert_eq!(looked_up.nlink, 2);
        assert_eq!(inline.unwrap().as_slice(), b"xxxxxxxx");

        // Unlink one hardlink: tombstone dentry + decrement nlink while preserving inline_data
        meta.nlink = 1;
        pm.record_dentry(1, b"orig.txt".to_vec(), 4, 0, 0);
        pm.record_inode(4, meta, Some(Arc::new(vec![b'x'; 8])));
        assert_eq!(pm.lookup_dentry(1, b"orig.txt"), Some(None));
        assert_eq!(pm.lookup_dentry(1, b"link.txt"), Some(Some((42, 2))));
        let (seq2, looked_up2, inline2) = pm.lookup_inode(42).unwrap();
        assert_eq!(seq2, 4);
        assert_eq!(looked_up2.nlink, 1);
        assert_eq!(inline2.unwrap().as_slice(), b"xxxxxxxx");
    }

    #[test]
    fn open_files_defers_unlinked_gc_until_last_release() {
        let mut of = OpenFiles::default();
        of.inc(77);
        of.inc(77);
        assert_eq!(of.count(77), 2);
        of.unlinked_pending_gc.insert(77);
        assert!(!of.dec(77));
        assert_eq!(of.count(77), 1);
        assert!(of.dec(77));
        assert_eq!(of.count(77), 0);
        assert!(!of.unlinked_pending_gc.contains(&77));
        assert!(!of.dec(77));
    }
}
