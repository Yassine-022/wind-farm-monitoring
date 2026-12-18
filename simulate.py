"""Generate three fictional sensor streams. Default mode runs offline."""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from paho.mqtt import publish

from consumer import (DATE_FIELD, DATE_FORMAT, MQTT_HOST, NUMERIC_FIELDS,
                      TOPIC_PREFIX, TURBINES, build_stream_fields, parse_and_validate)


def readings(rounds, start):
    rng = random.Random(42)
    for index in range(rounds):
        stamp = (start + timedelta(seconds=index)).strftime(DATE_FORMAT)
        for turbine in TURBINES:
            speed = round(rng.uniform(3, 16), 2)
            power = round(min(2000, 0.95 * speed ** 3), 2)
            data = dict(zip(NUMERIC_FIELDS, [speed, round(power / 3600, 4), power]))
            data[DATE_FIELD] = stamp
            yield TOPIC_PREFIX + turbine, {"turbine_id": turbine, "# row": index, "data": data}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    start = datetime.now(timezone.utc)
    for topic, reading in readings(args.rounds, start):
        if args.publish:
            if reading["# row"] and reading["turbine_id"] == TURBINES[0]:
                time.sleep(1)
            publish.single(topic, json.dumps(reading), qos=1, hostname=MQTT_HOST)
            print("Published", topic, reading["# row"])
        else:
            parsed, _ = parse_and_validate(topic, json.dumps(reading))
            print(json.dumps(build_stream_fields(parsed)))
