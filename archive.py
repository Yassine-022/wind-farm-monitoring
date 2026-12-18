"""Replay a Redis stream into MongoDB or write a flat CSV to stdout."""
import argparse
import csv
import json
import os
import sys

import redis
from pymongo import MongoClient

from consumer import REDIS_HOST, STREAM_NAME, NUMERIC_FIELDS


def flatten(entry_id, fields):
    data = json.loads(fields["payload"])["data"]
    return {"_id": entry_id, "turbine_id": fields["turbine_id"], "row": int(fields["row"]),
            "timestamp": fields["timestamp"], **{key: data[key] for key in NUMERIC_FIELDS}}


def archive(stream, collection):
    cursor = "0-0"
    while True:
        for _, batch in stream.xread({STREAM_NAME: cursor}, count=200, block=5000):
            for entry_id, fields in batch:
                doc = flatten(entry_id, fields)
                collection.replace_one({"_id": entry_id}, doc, upsert=True)
                cursor = entry_id


def export(collection, out):
    writer = csv.DictWriter(out, ["_id", "turbine_id", "row", "timestamp", *NUMERIC_FIELDS])
    writer.writeheader()
    writer.writerows(collection.find({}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", action="store_true")
    args = parser.parse_args()
    with MongoClient(os.getenv("MONGO_HOST", "127.0.0.1")) as client:
        collection = client.windfarm.readings
        if args.export:
            export(collection, sys.stdout)
        else:
            archive(redis.Redis(host=REDIS_HOST, decode_responses=True), collection)
