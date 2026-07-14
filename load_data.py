#!/usr/bin/env python3
"""
Bulk-load synthetic BBA account documents into MongoDB (GRDM performance test).

Generates unique 18-character account IDs in _id, a shared locationId, BSON dates
for bbaAddDate/bbaModDate, and all fields from sample-document.json / REQUIREMENTS.md.

Examples:
  export MONGODB_URI="mongodb://localhost:27017"
  python load_data.py --count 10000 --drop          # smoke test
  python load_data.py --count 70000000 --workers 8  # full load
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from multiprocessing import Process, Queue
from typing import Any

from pymongo import MongoClient, WriteConcern
from pymongo.collection import Collection
from pymongo.errors import BulkWriteError

UTC = timezone.utc

# Phase-1 default; override with --location-id
DEFAULT_LOCATION_ID = "00123456"

# Oracle CHAR max lengths (non-date fields)
FIELD_WIDTHS: dict[str, int] = {
    "bbaFen": 2,
    "bbaDda": 17,
    "bbaDdaLen": 2,
    "bbaAcctStatus": 1,
    "bbaSysId": 1,
    "bbaSavingInd": 1,
    "bbaBcfCode": 12,
    "bbaLines1": 35,
    "bbaLines2": 35,
    "bbaLines3": 35,
    "bbaLines4": 35,
    "bbaCtryCode": 3,
    "bbaBankNum": 4,
    "bbaCustId": 10,
    "bbaCustCost": 9,
    "bbaCustOff1": 9,
    "bbaCustOff2": 9,
    "bbaZbaBank": 4,
    "bbaZbaAcct": 17,
    "bbaSbsCust": 17,
    "bbaAcctStatCd": 2,
    "bbaAcctLob1": 3,
    "bbaAcctLob2": 2,
    "bbaAcctSuppMail": 2,
    "bbaCustType": 1,
    "bbaMisc": 112,
    "bbaSapCostCtr": 6,
    "bbaCity": 32,
    "bbaState": 2,
    "bbaZip": 9,
    "bbaFrmtLastAddrLine": 35,
    "bbaMisType": 3,
}


def pad(value: str, width: int) -> str:
    """Left-align and pad with spaces to fixed CHAR width."""
    return value[:width].ljust(width)


def account_id_from_seq(seq: int) -> str:
    """Unique 18-digit zero-padded account ID for _id."""
    if seq < 0 or seq >= 10**18:
        raise ValueError(f"sequence {seq} out of range for 18-digit account IDs")
    return f"{seq:018d}"


def build_document(seq: int, location_id: str) -> dict[str, Any]:
    """Build one MongoDB document from a monotonic sequence number."""
    account_id = account_id_from_seq(seq)
    bba_dda = account_id[:17]

    # Deterministic dates: add in 2015–2024, mod 0–364 days later (UTC midnight)
    add_day = seq % 3650
    mod_offset = seq % 365
    bba_add = datetime(2015, 1, 1, tzinfo=UTC) + timedelta(days=add_day)
    bba_mod = bba_add + timedelta(days=mod_offset)

    cust_suffix = f"{seq % 10_000_000:07d}"
    misc_body = (
        f"GRDM bench seq={seq} account={account_id} "
        f"location={location_id}"
    )

    return {
        "_id": account_id,
        "locationId": location_id,
        "bbaFen": pad("US", FIELD_WIDTHS["bbaFen"]),
        "bbaDda": pad(bba_dda, FIELD_WIDTHS["bbaDda"]),
        "bbaDdaLen": pad("17", FIELD_WIDTHS["bbaDdaLen"]),
        "bbaAcctStatus": pad("A", FIELD_WIDTHS["bbaAcctStatus"]),
        "bbaSysId": pad("1", FIELD_WIDTHS["bbaSysId"]),
        "bbaSavingInd": pad("N", FIELD_WIDTHS["bbaSavingInd"]),
        "bbaBcfCode": pad(f"BCF{seq % 10**9:09d}", FIELD_WIDTHS["bbaBcfCode"]),
        "bbaLines1": pad("123 Main Street", FIELD_WIDTHS["bbaLines1"]),
        "bbaLines2": pad("Suite 400", FIELD_WIDTHS["bbaLines2"]),
        "bbaLines3": pad("", FIELD_WIDTHS["bbaLines3"]),
        "bbaLines4": pad("", FIELD_WIDTHS["bbaLines4"]),
        "bbaCtryCode": pad("USA", FIELD_WIDTHS["bbaCtryCode"]),
        "bbaBankNum": pad(f"{seq % 10**4:04d}", FIELD_WIDTHS["bbaBankNum"]),
        "bbaCustId": pad(f"C{cust_suffix}", FIELD_WIDTHS["bbaCustId"]),
        "bbaCustCost": pad(f"CC{cust_suffix[:7]}", FIELD_WIDTHS["bbaCustCost"]),
        "bbaCustOff1": pad(f"O1{cust_suffix[:7]}", FIELD_WIDTHS["bbaCustOff1"]),
        "bbaCustOff2": pad(f"O2{cust_suffix[:7]}", FIELD_WIDTHS["bbaCustOff2"]),
        "bbaZbaBank": pad(f"{(seq + 1) % 10**4:04d}", FIELD_WIDTHS["bbaZbaBank"]),
        "bbaZbaAcct": pad(f"{seq % 10**17:017d}", FIELD_WIDTHS["bbaZbaAcct"]),
        "bbaSbsCust": pad(f"S{seq % 10**16:016d}", FIELD_WIDTHS["bbaSbsCust"]),
        "bbaAddDate": bba_add,
        "bbaModDate": bba_mod,
        "bbaAcctStatCd": pad("01", FIELD_WIDTHS["bbaAcctStatCd"]),
        "bbaAcctLob1": pad("LOB", FIELD_WIDTHS["bbaAcctLob1"]),
        "bbaAcctLob2": pad(f"{seq % 100:02d}", FIELD_WIDTHS["bbaAcctLob2"]),
        "bbaAcctSuppMail": pad("Y", FIELD_WIDTHS["bbaAcctSuppMail"]),
        "bbaCustType": pad("C", FIELD_WIDTHS["bbaCustType"]),
        "bbaMisc": pad(misc_body, FIELD_WIDTHS["bbaMisc"]),
        "bbaSapCostCtr": pad(f"SAP{seq % 10**3:03d}", FIELD_WIDTHS["bbaSapCostCtr"]),
        "bbaCity": pad("New York", FIELD_WIDTHS["bbaCity"]),
        "bbaState": pad("NY", FIELD_WIDTHS["bbaState"]),
        "bbaZip": pad(f"{10000 + (seq % 89999)}", FIELD_WIDTHS["bbaZip"]),
        "bbaFrmtLastAddrLine": pad("New York, NY 10001", FIELD_WIDTHS["bbaFrmtLastAddrLine"]),
        "bbaMisType": pad(f"{seq % 10**3:03d}", FIELD_WIDTHS["bbaMisType"]),
    }


def insert_batch(collection: Collection, batch: list[dict[str, Any]], ordered: bool) -> int:
    if not batch:
        return 0
    try:
        result = collection.insert_many(batch, ordered=ordered)
        return len(result.inserted_ids)
    except BulkWriteError as exc:
        inserted = exc.details.get("nInserted", 0)
        write_errors = exc.details.get("writeErrors", [])
        if write_errors:
            first = write_errors[0]
            code = first.get("code")
            msg = first.get("errmsg", "")
            hint = ""
            if code == 11000:
                hint = (
                    " Duplicate _id: workers may overlap (fixed in current script) "
                    "or the collection already has data — re-run with --drop, "
                    "or resume with --start-seq."
                )
            raise RuntimeError(
                f"Bulk write failed after {inserted} inserts: "
                f"code={code} msg={msg}.{hint}"
            ) from exc
        return inserted


def worker(
    worker_id: int,
    start_seq: int,
    end_seq: int,
    uri: str,
    database: str,
    collection_name: str,
    location_id: str,
    batch_size: int,
    ordered: bool,
    write_concern_w: int | str,
    progress_queue: Queue,
) -> None:
    client = MongoClient(uri)
    wc = WriteConcern(w=write_concern_w)
    collection = client[database].get_collection(
        collection_name, write_concern=wc
    )

    batch: list[dict[str, Any]] = []
    inserted = 0

    for seq in range(start_seq, end_seq):
        batch.append(build_document(seq, location_id))
        if len(batch) >= batch_size:
            inserted += insert_batch(collection, batch, ordered)
            batch.clear()

    if batch:
        inserted += insert_batch(collection, batch, ordered)

    client.close()
    progress_queue.put((worker_id, inserted))


def split_ranges(total: int, workers: int) -> list[tuple[int, int]]:
    """Partition [0, total) into (offset, size) pairs for each worker."""
    base, remainder = divmod(total, workers)
    ranges: list[tuple[int, int]] = []
    offset = 0
    for i in range(workers):
        size = base + (1 if i < remainder else 0)
        ranges.append((offset, size))
        offset += size
    return ranges


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load synthetic GRDM account documents into MongoDB."
    )
    parser.add_argument(
        "--uri",
        default=os.environ.get("MONGODB_URI", "mongodb://localhost:27017"),
        help="MongoDB connection URI (default: $MONGODB_URI or localhost)",
    )
    parser.add_argument("--database", default="grdm", help="Database name")
    parser.add_argument(
        "--collection", default="accounts", help="Collection name"
    )
    parser.add_argument(
        "--count",
        type=int,
        default=70_000_000,
        help="Number of documents to insert (default: 70_000_000)",
    )
    parser.add_argument(
        "--start-seq",
        type=int,
        default=0,
        help="First sequence number (default: 0); _id = zero-padded seq",
    )
    parser.add_argument(
        "--location-id",
        default=DEFAULT_LOCATION_ID,
        help=f"8-digit locationId on every document (default: {DEFAULT_LOCATION_ID})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=5000,
        help="insert_many batch size per worker (default: 5000)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Parallel loader processes (default: 4)",
    )
    parser.add_argument(
        "--ordered",
        action="store_true",
        help="Use ordered insert_many (slower; default is unordered)",
    )
    parser.add_argument(
        "--write-concern",
        default="1",
        help='Write concern w value: "1", "majority", etc. (default: 1)',
    )
    parser.add_argument(
        "--drop",
        action="store_true",
        help="Drop the collection before loading",
    )
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="Skip post-load count verification",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if args.count <= 0:
        raise SystemExit("--count must be positive")
    if args.workers <= 0:
        raise SystemExit("--workers must be positive")
    if args.batch_size <= 0:
        raise SystemExit("--batch-size must be positive")
    if len(args.location_id) != 8 or not args.location_id.isdigit():
        raise SystemExit("--location-id must be exactly 8 digits")
    end_seq = args.start_seq + args.count
    if end_seq > 10**18:
        raise SystemExit(
            f"start-seq + count ({end_seq}) exceeds 18-digit account ID space"
        )


def main() -> int:
    args = parse_args()
    validate_args(args)

    write_w: int | str
    if args.write_concern.isdigit():
        write_w = int(args.write_concern)
    else:
        write_w = args.write_concern

    client = MongoClient(args.uri)
    db = client[args.database]
    coll = db[args.collection]

    if args.drop:
        print(f"Dropping {args.database}.{args.collection} ...")
        coll.drop()
    else:
        existing = coll.estimated_document_count()
        if existing > 0:
            print(
                f"Warning: {args.database}.{args.collection} already has ~{existing:,} "
                f"documents. Re-loading the same seq range will cause E11000 duplicate "
                f"_id errors. Use --drop or set --start-seq to continue after the "
                f"highest loaded sequence.",
                file=sys.stderr,
            )

    end_seq = args.start_seq + args.count
    ranges = split_ranges(args.count, args.workers)
    print(
        f"Loading {args.count:,} documents into {args.database}.{args.collection}\n"
        f"  URI:         {args.uri}\n"
        f"  locationId:  {args.location_id}\n"
        f"  seq range:   [{args.start_seq:,}, {end_seq:,})\n"
        f"  workers:     {args.workers}\n"
        f"  batch size:  {args.batch_size}\n"
        f"  ordered:     {args.ordered}\n"
        f"  write concern: w={write_w!r}\n"
        "  worker seq ranges:"
    )
    for worker_id, (offset, size) in enumerate(ranges):
        w_start = args.start_seq + offset
        w_end = w_start + size
        print(f"    worker {worker_id}: [{w_start:,}, {w_end:,})  ({size:,} docs)")

    progress_queue: Queue = Queue()
    processes: list[Process] = []
    t0 = time.perf_counter()

    for worker_id, (offset, size) in enumerate(ranges):
        start = args.start_seq + offset
        end = start + size
        proc = Process(
            target=worker,
            args=(
                worker_id,
                start,
                end,
                args.uri,
                args.database,
                args.collection,
                args.location_id,
                args.batch_size,
                args.ordered,
                write_w,
                progress_queue,
            ),
        )
        proc.start()
        processes.append(proc)

    total_inserted = 0
    for _ in processes:
        worker_id, count = progress_queue.get()
        total_inserted += count
        print(f"  worker {worker_id} finished: {count:,} inserts")

    for proc in processes:
        proc.join()
        if proc.exitcode != 0:
            raise SystemExit(f"Worker exited with code {proc.exitcode}")

    elapsed = time.perf_counter() - t0
    rate = total_inserted / elapsed if elapsed > 0 else 0
    print(
        f"\nLoad complete: {total_inserted:,} documents in {elapsed:.1f}s "
        f"({rate:,.0f} docs/s)"
    )

    if not args.no_verify:
        doc_count = coll.count_documents({})
        print(f"Collection count: {doc_count:,}")
        if doc_count != args.count and not args.drop:
            print(
                "Warning: count differs from --count (collection may have had data).",
                file=sys.stderr,
            )
        elif args.drop and doc_count != args.count:
            print(
                f"Warning: expected {args.count:,} documents, found {doc_count:,}.",
                file=sys.stderr,
            )

    client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
