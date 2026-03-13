from google.cloud import bigtable
from google.cloud.bigtable.row import DirectRow
from google.cloud.bigtable.row_filters import (
    TimestampRangeFilter,
    TimestampRange,
    CellsColumnLimitFilter,
    RowFilterChain
)
from google.api_core.retry import Retry
from google.api_core.exceptions import Aborted, DeadlineExceeded, ServiceUnavailable
from concurrent.futures import ThreadPoolExecutor, as_completed, Future
from datetime import datetime, timezone
import base64
import os
import time
import threading
import gc
from collections import deque
from typing import List, Tuple, Optional, Dict
import logging

# Optional memory monitoring
try:
    import psutil
    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False
    print("Warning: psutil not available. Memory monitoring disabled.")

# ==================================================
# CONFIG (OPTIMIZED FOR LARGE TABLES)
# ==================================================
SRC_PROJECT = ""
SRC_INSTANCE = ""
SRC_TABLE_ID = ""

DST_PROJECT = ""
DST_INSTANCE = ""
DST_TABLE_ID = ""

# Optimized settings for large tables
BATCH_SIZE = 100                    # Increased from 10
WRITE_THREADS = 4                   # Increased from 1
MAX_IN_FLIGHT_BATCHES = 8          # Increased from 2
MAX_RETRY_ATTEMPTS = 3             # New: retry failed writes
RETRY_DELAY_BASE = 2               # New: exponential backoff base

CHECKPOINT_EVERY = 500             # Increased from 100
LOG_EVERY = 500                    # Increased from 100
MEMORY_CHECK_EVERY = 1000          # New: memory monitoring

# Memory management
MAX_MEMORY_USAGE_PCT = 80          # New: max memory usage percentage
GC_THRESHOLD = 5000                # New: force GC every N rows

WATERMARK_FILE = "./bt_watermark.txt"
LOG_FILE = "./bt_sync.log"

# ==================================================
# ENHANCED LOGGING
# ==================================================
log_lock = threading.Lock()

# Setup proper logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

def log(msg, level=logging.INFO):
    logger.log(level, msg)

# ==================================================
# MEMORY MONITORING
# ==================================================
def check_memory_usage():
    """Check current memory usage and trigger GC if needed"""
    if not PSUTIL_AVAILABLE:
        # Fallback: just trigger GC periodically without monitoring
        gc.collect()
        return False
    
    try:
        process = psutil.Process()
        memory_percent = process.memory_percent()
        
        if memory_percent > MAX_MEMORY_USAGE_PCT:
            log(f"High memory usage: {memory_percent:.1f}% - triggering GC", logging.WARNING)
            gc.collect()
            return True
        return False
    except Exception as e:
        log(f"Memory monitoring error: {e} - triggering GC as fallback", logging.WARNING)
        gc.collect()
        return False

# ==================================================
# WATERMARK MANAGEMENT (ENHANCED)
# ==================================================
def load_watermark():
    """Load watermark with better error handling"""
    if not os.path.exists(WATERMARK_FILE):
        log("No watermark file found, starting from beginning")
        return 0, b""
    
    try:
        with open(WATERMARK_FILE, 'r') as f:
            raw = f.read().strip()
        
        if not raw:
            log("Empty watermark file, starting from beginning")
            return 0, b""
        
        parts = raw.split("|", 1)
        ts = int(parts[0])
        rk = base64.b64decode(parts[1]) if len(parts) == 2 and parts[1] else b""
        
        log(f"Loaded watermark: ts={ts}, row_key={rk}")
        return ts, rk
        
    except Exception as e:
        log(f"Error loading watermark: {e} - starting from beginning", logging.WARNING)
        return 0, b""

def save_watermark(ts, row_key):
    """Save watermark with atomic write"""
    temp_file = WATERMARK_FILE + ".tmp"
    try:
        with open(temp_file, "w") as f:
            f.write(f"{ts}|{base64.b64encode(row_key).decode()}")
        os.rename(temp_file, WATERMARK_FILE)
        log(f"Saved watermark: ts={ts}, row_key={row_key}")
    except Exception as e:
        log(f"Error saving watermark: {e}", logging.ERROR)
        if os.path.exists(temp_file):
            os.remove(temp_file)

# ==================================================
# ENHANCED RETRY LOGIC
# ==================================================
retry_config = Retry(
    predicate=lambda e: isinstance(e, (Aborted, ServiceUnavailable, DeadlineExceeded)),
    initial=1.0,
    maximum=60.0,
    multiplier=2.0,
    deadline=300.0
)

# ==================================================
# CLIENTS
# ==================================================
src_client = bigtable.Client(project=SRC_PROJECT, admin=False)
dst_client = bigtable.Client(project=DST_PROJECT, admin=False)

src_table = src_client.instance(SRC_INSTANCE).table(SRC_TABLE_ID)
dst_table = dst_client.instance(DST_INSTANCE).table(DST_TABLE_ID)

# ==================================================
# ENHANCED WRITE OPERATIONS
# ==================================================
class BatchResult:
    def __init__(self, batch_id: int, rows: List[DirectRow]):
        self.batch_id = batch_id
        self.rows = rows
        self.original_count = len(rows)
        self.written = 0
        self.failed = 0
        self.failed_rows = []
        self.retry_count = 0

def write_batch_with_retry(batch_result: BatchResult) -> BatchResult:
    """Write batch with retry logic for failed rows"""
    rows_to_write = batch_result.failed_rows if batch_result.retry_count > 0 else batch_result.rows
    
    try:
        statuses = dst_table.mutate_rows(rows_to_write, retry=retry_config)
        
        batch_result.failed_rows.clear()
        batch_result.written = 0
        batch_result.failed = 0
        
        for i, status in enumerate(statuses):
            if status.code == 0:
                batch_result.written += 1
            else:
                batch_result.failed += 1
                batch_result.failed_rows.append(rows_to_write[i])
                log(f"Write failed for row {rows_to_write[i].row_key}: {status.message}", logging.WARNING)
        
        # If we have failures and haven't exceeded retry limit, mark for retry
        if batch_result.failed_rows and batch_result.retry_count < MAX_RETRY_ATTEMPTS:
            batch_result.retry_count += 1
            delay = RETRY_DELAY_BASE ** batch_result.retry_count
            log(f"Batch {batch_result.batch_id}: {batch_result.failed} failures, retrying in {delay}s (attempt {batch_result.retry_count})")
            time.sleep(delay)
            return write_batch_with_retry(batch_result)
        
        if batch_result.failed_rows:
            log(f"Batch {batch_result.batch_id}: {batch_result.failed} rows permanently failed after {batch_result.retry_count} retries", logging.ERROR)
        
        return batch_result
        
    except Exception as e:
        log(f"Batch {batch_result.batch_id} write exception: {e}", logging.ERROR)
        batch_result.failed = len(rows_to_write)
        batch_result.written = 0
        
        if batch_result.retry_count < MAX_RETRY_ATTEMPTS:
            batch_result.retry_count += 1
            delay = RETRY_DELAY_BASE ** batch_result.retry_count
            log(f"Retrying batch {batch_result.batch_id} in {delay}s (attempt {batch_result.retry_count})")
            time.sleep(delay)
            return write_batch_with_retry(batch_result)
        
        log(f"Batch {batch_result.batch_id} permanently failed after {batch_result.retry_count} retries", logging.ERROR)
        return batch_result

# ==================================================
# MAIN SYNC LOGIC (FINAL ROBUST VERSION)
# ==================================================
def sync_table():
    """Final robust table sync that ensures data integrity"""
    executor = ThreadPoolExecutor(max_workers=WRITE_THREADS)
    
    # Counters - CRITICAL: Only count rows that are actually processed
    rows_read = 0           # Raw rows from BigTable scan
    rows_processed = 0      # Rows actually added to batches
    rows_written = 0        # Successfully written rows
    rows_failed = 0         # Failed rows
    batch_counter = 0
    start_time = time.time()
    
    # Load starting position
    last_ts, last_row_key = load_watermark()
    log(f"Starting sync from watermark ts={last_ts}, row_key={last_row_key}")
    
    # Track in-flight operations
    in_flight_futures: List[Future[BatchResult]] = []
    
    try:
        while True:
            try:
                # Setup row filter - only use timestamp filter if we have a watermark
                if last_ts > 0:
                    # Resume from watermark timestamp
                    start_dt = datetime.fromtimestamp(last_ts / 1_000_000, tz=timezone.utc)
                    row_filter = RowFilterChain([
                        TimestampRangeFilter(TimestampRange(start=start_dt)),
                        CellsColumnLimitFilter(1),
                    ])
                    log(f"Resuming scan from watermark timestamp {start_dt}")
                else:
                    # Fresh start - scan all data without timestamp filter
                    row_filter = CellsColumnLimitFilter(1)
                    log("Starting fresh scan - no timestamp filter (scanning all data)")
                
                rows = src_table.read_rows(filter_=row_filter, retry=retry_config)
                
                batch = []
                watermark_moved = False
                rows_in_current_scan = 0
                
                for row in rows:
                    rows_read += 1
                    
                    # Calculate row max timestamp
                    row_max_ts = 0
                    for cf, cols in row.cells.items():
                        for col, cells in cols.items():
                            ts = int(cells[0].timestamp.timestamp() * 1_000_000)
                            row_max_ts = max(row_max_ts, ts)
                    
                    # Skip already processed rows (resume safety)
                    if row_max_ts == last_ts and row.row_key <= last_row_key:
                        continue
                    
                    # CRITICAL: Only count rows that we actually process
                    rows_processed += 1
                    rows_in_current_scan += 1
                    
                    # Create new row for destination
                    new_row = DirectRow(row.row_key)
                    for cf, cols in row.cells.items():
                        for col, cells in cols.items():
                            cell = cells[0]
                            new_row.set_cell(cf, col, cell.value, timestamp=cell.timestamp)
                    
                    batch.append(new_row)
                    
                    # Update watermark if we've advanced
                    if (row_max_ts > last_ts or 
                        (row_max_ts == last_ts and row.row_key > last_row_key)):
                        last_ts = row_max_ts
                        last_row_key = row.row_key
                        watermark_moved = True
                    
                    # Submit batch when full
                    if len(batch) >= BATCH_SIZE:
                        batch_counter += 1
                        batch_result = BatchResult(batch_counter, batch.copy())
                        future = executor.submit(write_batch_with_retry, batch_result)
                        in_flight_futures.append(future)
                        batch.clear()
                        
                        # Control in-flight batches
                        while len(in_flight_futures) >= MAX_IN_FLIGHT_BATCHES:
                            completed_future = in_flight_futures.pop(0)
                            result = completed_future.result()
                            rows_written += result.written
                            rows_failed += result.failed
                    
                    # Periodic maintenance
                    if rows_processed % CHECKPOINT_EVERY == 0:
                        # Wait for all in-flight batches before checkpoint
                        while in_flight_futures:
                            completed_future = in_flight_futures.pop(0)
                            result = completed_future.result()
                            rows_written += result.written
                            rows_failed += result.failed
                        
                        save_watermark(last_ts, last_row_key)
                        log(f"Checkpoint at row {rows_processed}")
                    
                    if rows_processed % LOG_EVERY == 0:
                        rate = rows_processed / max(int(time.time() - start_time), 1)
                        log(f"Read={rows_read} Processed={rows_processed} Written={rows_written} Failed={rows_failed} InFlight={len(in_flight_futures)} Rate={rate:.1f} rows/sec")
                    
                    if rows_processed % MEMORY_CHECK_EVERY == 0:
                        check_memory_usage()
                    
                    if rows_processed % GC_THRESHOLD == 0:
                        gc.collect()
                
                # Submit final batch if any
                if batch:
                    batch_counter += 1
                    batch_result = BatchResult(batch_counter, batch.copy())
                    future = executor.submit(write_batch_with_retry, batch_result)
                    in_flight_futures.append(future)
                
                # Wait for all remaining batches
                log(f"Waiting for {len(in_flight_futures)} remaining batches...")
                while in_flight_futures:
                    completed_future = in_flight_futures.pop(0)
                    result = completed_future.result()
                    rows_written += result.written
                    rows_failed += result.failed
                
                log(f"Scan iteration complete: {rows_in_current_scan} rows processed")
                log(f"Current totals: Read={rows_read} Processed={rows_processed} Written={rows_written} Failed={rows_failed}")
                
                if watermark_moved:
                    log("Watermark advanced – continuing scan")
                    save_watermark(last_ts, last_row_key)
                    time.sleep(1)  # Brief pause before next iteration
                    continue
                else:
                    log("Watermark did not advance – FULL SCAN COMPLETE")
                    break
                    
            except DeadlineExceeded as e:
                log(f"DeadlineExceeded: {e} – restarting stream safely")
                # Wait for in-flight batches before restarting
                while in_flight_futures:
                    completed_future = in_flight_futures.pop(0)
                    result = completed_future.result()
                    rows_written += result.written
                    rows_failed += result.failed
                
                save_watermark(last_ts, last_row_key)
                log(f"After exception: Read={rows_read} Processed={rows_processed} Written={rows_written} Failed={rows_failed}")
                time.sleep(5)  # Longer pause on deadline exceeded
                continue
                
            except Exception as e:
                log(f"Unexpected error: {e}", logging.ERROR)
                # Wait for in-flight batches before handling error
                while in_flight_futures:
                    completed_future = in_flight_futures.pop(0)
                    result = completed_future.result()
                    rows_written += result.written
                    rows_failed += result.failed
                
                save_watermark(last_ts, last_row_key)
                log(f"After exception: Read={rows_read} Processed={rows_processed} Written={rows_written} Failed={rows_failed}")
                time.sleep(10)  # Longer pause on unexpected errors
                continue
    
    finally:
        # Ensure all batches complete before shutdown
        while in_flight_futures:
            completed_future = in_flight_futures.pop(0)
            result = completed_future.result()
            rows_written += result.written
            rows_failed += result.failed
        
        executor.shutdown(wait=True)
        save_watermark(last_ts, last_row_key)
        
        # Final summary
        total_time = int(time.time() - start_time)
        log("=" * 50)
        log("SYNC COMPLETE")
        log(f"Rows read from source : {rows_read}")
        log(f"Rows processed        : {rows_processed}")
        log(f"Rows written          : {rows_written}")
        log(f"Rows failed           : {rows_failed}")
        log(f"Success rate          : {(rows_written/(rows_written+rows_failed)*100):.2f}%" if (rows_written+rows_failed) > 0 else "N/A")
        log(f"Final watermark ts={last_ts}, row_key={last_row_key}")
        log(f"Total time            : {total_time}s")
        log(f"Average rate          : {rows_processed/max(total_time, 1):.1f} rows/sec")
        
        # Data integrity verification
        if rows_processed != (rows_written + rows_failed):
            log(f"DATA INTEGRITY ERROR: Processed ({rows_processed}) != Written + Failed ({rows_written + rows_failed})", logging.ERROR)
            log("This indicates a bug in batch processing logic!", logging.ERROR)
        else:
            log("✓ DATA INTEGRITY CHECK PASSED: All processed rows accounted for")
        
        # Additional check for skipped rows
        skipped_rows = rows_read - rows_processed
        if skipped_rows > 0:
            log(f"Note: {skipped_rows} rows were skipped (already processed in previous runs)")
        
        log("=" * 50)

# ==================================================
# MAIN EXECUTION
# ==================================================
if __name__ == "__main__":
    log("Starting final robust BigTable sync")
    log(f"Configuration: BATCH_SIZE={BATCH_SIZE}, WRITE_THREADS={WRITE_THREADS}, MAX_IN_FLIGHT_BATCHES={MAX_IN_FLIGHT_BATCHES}")
    
    try:
        sync_table()
    except KeyboardInterrupt:
        log("Sync interrupted by user", logging.WARNING)
    except Exception as e:
        log(f"Sync failed with error: {e}", logging.ERROR)
        raise
