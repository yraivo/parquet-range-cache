"""Run the GCS race and remove readable object versions under its unique prefix.

Read the bucket and short-lived access token as two lines on stdin.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


class Storage:
    def __init__(self, bucket, credential):
        self.url = "https://storage.googleapis.com/storage/v1/b/" + urllib.parse.quote(bucket)
        self.headers = {"Authorization": "Bearer " + credential}

    def request(self, path="", method="GET", **params):
        url = self.url + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, headers=self.headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                content = response.read()
                return response.status, json.loads(content) if content else {}
        except urllib.error.HTTPError as error:
            return error.code, {}

    def versions(self, prefix):
        params = {"prefix": prefix, "versions": "true",
                  "fields": "nextPageToken,items(name,generation)"}
        while True:
            code, body = self.request("/o", **params)
            if code != 200:
                raise RuntimeError("list_versions HTTP=" + str(code))
            yield from body.get("items", [])
            if "nextPageToken" not in body:
                break
            params["pageToken"] = body["nextPageToken"]

    def cleanup(self, prefix, object_name):
        start = time.monotonic()
        versions = list(self.versions(prefix))
        failures = []
        for version in versions:
            path = "/o/" + urllib.parse.quote(version["name"], safe="")
            code, _ = self.request(path, "DELETE", generation=version["generation"])
            print(f"cleanup generation={version['generation']} HTTP={code}")
            if code not in (204, 404):
                failures.append(code)
        path = "/o/" + urllib.parse.quote(object_name, safe="")
        code, _ = self.request(path)
        remaining = len(list(self.versions(prefix)))
        elapsed = (time.monotonic() - start) * 1000
        print(f"cleanup read_current_HTTP={code} readable_versions_remaining={remaining}"
              f" ms={elapsed:.3f}")
        return not failures and code == 404 and remaining == 0


def main():
    if len(sys.argv) != 2:
        print("usage: python3 scripts/run_m4_gcs.py <verifier-executable>")
        return 2
    bucket = sys.stdin.readline().strip()
    credential = sys.stdin.readline().strip()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]+", bucket) or not credential:
        print("input status=MissingBucketOrToken")
        return 2

    prefix = f"prc-m4-generation-race/{uuid.uuid4().hex}/"
    object_name = prefix + "payload.bin"
    print(f"object=gs://<us-central1-test-bucket>/{object_name}")
    storage = Storage(bucket, credential)
    passed = False
    cleaned = False
    try:
        code, metadata = storage.request(fields="location,versioning")
        location = metadata.get("location", "unknown").lower()
        versioning = metadata.get("versioning", {}).get("enabled")
        print(f"bucket_metadata HTTP={code} location={location} versioning={versioning}")
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("GOOGLE_CLOUD_CPP_", "CLOUDSDK_"))}
        result = subprocess.run(
            [str(Path(sys.argv[1]).resolve())],
            input=f"{bucket}/{object_name}\n{credential}\n",
            text=True, capture_output=True, timeout=120, env=env, check=False,
        )
        for output in (result.stdout, result.stderr):
            clean = output.replace(credential, "<token>")
            clean = clean.replace(bucket, "<us-central1-test-bucket>")
            clean = re.sub(r"ya29\.[A-Za-z0-9._-]+", "<token>", clean)
            if clean:
                print(clean, end="")
        passed = result.returncode == 0
        print(f"verifier exit={result.returncode}")
    except (OSError, TimeoutError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"verifier exception={type(error).__name__}")
    finally:
        try:
            cleaned = storage.cleanup(prefix, object_name)
        except (OSError, RuntimeError, ValueError) as error:
            print(f"cleanup exception={type(error).__name__}")
            if isinstance(error, RuntimeError) and re.fullmatch(
                r"list_versions HTTP=\d{3}", str(error)
            ):
                print(str(error))
    return 0 if passed and cleaned else 1


if __name__ == "__main__":
    sys.exit(main())
