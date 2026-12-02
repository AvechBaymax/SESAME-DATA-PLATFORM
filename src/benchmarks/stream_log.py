"""Throughput of the sensor stream's Silver micro-batches, from its log.

  docker logs spark-streaming 2>&1 | python -m benchmarks.stream_log
  docker logs --since 30m spark-streaming 2>&1 | python -m benchmarks.stream_log --min-messages 1000

Reads the "[sensor_silver] batch N: ..." lines that jobs/sensor_stream.py prints
for each micro-batch and sums messages and processing seconds.
"""
import argparse
import json
import sys

from benchmarks.evaluation import parse_stream_log, stream_log_report


def main(argv=None):
    ap = argparse.ArgumentParser(description="Sensor stream throughput from its log (stdin)")
    ap.add_argument("--min-messages", type=int, default=1,
                    help="only count batches with at least this many messages (skip idle ones)")
    args = ap.parse_args(argv)
    batches = parse_stream_log(sys.stdin)
    report = stream_log_report(batches, args.min_messages)
    print(f"{report['batches']} micro-batch(es) with >= {args.min_messages} message(s): "
          f"{report['messages']} messages in {report['busy_seconds']} s of processing "
          f"=> {report['messages_per_second']} msg/s; largest batch {report['largest_batch']}")
    print(f"batch duration (s): {report['batch_seconds']}")
    print("EVAL_JSON " + json.dumps(report))
    return 0 if batches else 1


if __name__ == "__main__":
    sys.exit(main())
