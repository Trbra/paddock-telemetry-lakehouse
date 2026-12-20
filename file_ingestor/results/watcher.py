import hashlib
import json
import os
import time
from pathlib import Path

import requests
from watchdog.events import FileSystemEventHandler
from watchdog.observers.polling import PollingObserver


RESULTS_PATH = Path(
    os.environ.get(
        "RESULTS_PATH",
        "/results"
    )
)

API_URL = os.environ.get(
    "API_URL",
    "http://api:8000"
)


def wait_until_stable(path, checks=3, delay=1):
    previous_size = -1
    stable_count = 0

    while stable_count < checks:
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            return False

        if size == previous_size:
            stable_count += 1
        else:
            stable_count = 0

        previous_size = size
        time.sleep(delay)

    return True


def sha256_file(path):
    digest = hashlib.sha256()

    with path.open("rb") as f:
        for chunk in iter(
            lambda: f.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def process_file(path):
    if path.suffix.lower() != ".json":
        return

    if not wait_until_stable(path):
        return

    try:
        raw = path.read_bytes()

        # ACC result files are UTF-16LE in our environment.
        # Detect UTF-16 by looking for null bytes near the beginning.
        if b"\x00" in raw[:100]:
            text = raw.decode("utf-16-le")
        else:
            text = raw.decode("utf-8-sig")

        payload = json.loads(text)

    except Exception as exc:
        print(
            f"Unable to parse {path}: {exc}"
        )
        return

    file_hash = sha256_file(path)

    event = {
        "event_id": file_hash,
        "schema_version": 1,
        "event_type": "results.file_discovered",
        "source_system": "results",
        "agent_id": "results-file-ingestor",
        "captured_at_utc": time.strftime(
            "%Y-%m-%dT%H:%M:%SZ",
            time.gmtime()
        ),
        "session_key": None,
        "payload": {
            "filename": path.name,
            "sha256": file_hash,
            "results": payload,
        },
    }

    try:
        response = requests.post(
            f"{API_URL}/api/v1/events",
            json=event,
            timeout=30,
        )

        response.raise_for_status()

        result = response.json()

        print(
            f"Results ingested: "
            f"{path.name} "
            f"({result.get('status', 'accepted')})"
        )

    except Exception as exc:
        print(
            f"Failed to submit {path}: {exc}"
        )

class ResultsHandler(FileSystemEventHandler):
    def on_created(self, event):
        if event.is_directory:
            return

        process_file(
            Path(event.src_path)
        )


def main():
    print(
        f"Watching results folder: "
        f"{RESULTS_PATH}"
    )

    RESULTS_PATH.mkdir(
        parents=True,
        exist_ok=True
    )

    observer = PollingObserver(
        timeout=2
    )

    observer.schedule(
        ResultsHandler(),
        str(RESULTS_PATH),
        recursive=True
    )

    observer.start()

    # Initial scan for files that already exist
    for path in RESULTS_PATH.rglob("*.json"):
        try:
            process_file(path)
        except Exception as exc:
            print(
                f"Failed initial import "
                f"{path}: {exc}"
            )

    try:
        while True:
            time.sleep(5)

    except KeyboardInterrupt:
        observer.stop()

    observer.join()


if __name__ == "__main__":
    main()
