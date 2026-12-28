"""Black-box checks. Compile TwinKV.java first, then run python3 test.py."""
import concurrent.futures
import contextlib
import http.client
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest


def request(port, path, data=None, claim=False):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        headers = {"If-None-Match": "*"} if claim else {}
        conn.request("GET" if data is None else "PUT", "/" + path, data, headers)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def wait_for(port, rev):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            if request(port, "revision") == (200, f"{rev}\n".encode()):
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError(f"Port {port} failed to reach revision {rev}")


@contextlib.contextmanager
def node(port, log, *source):
    proc = subprocess.Popen(["java", "TwinKV", str(port), str(log), *map(str, source)])
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)


class Cluster(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.log = pathlib.Path(folder.name) / "primary.log"
        self.copy = self.log.with_name("copy.log")
        with socket.socket() as a, socket.socket() as b:
            for sock in (a, b):
                sock.bind(("127.0.0.1", 0))
            self.p, self.r = a.getsockname()[1], b.getsockname()[1]

    def test_one_winner(self):
        with node(self.p, self.log):
            wait_for(self.p, 0)
            barrier = threading.Barrier(40, timeout=10)

            def attempt(i):
                barrier.wait()
                return request(self.p, "kv/seat", str(i).encode(), True)[0]

            with concurrent.futures.ThreadPoolExecutor(40) as pool:
                codes = list(pool.map(attempt, range(40)))
            self.assertEqual(codes.count(200), 1)
            self.assertEqual(codes.count(412), 39)
            winner = str(codes.index(200)).encode()
            self.assertEqual(request(self.p, "kv/seat"), (200, winner))
            self.assertEqual(request(self.p, "revision"), (200, b"1\n"))

        journal = self.log.read_bytes()
        with node(self.p, self.log):
            wait_for(self.p, 1)
            self.assertEqual(request(self.p, "kv/seat", b"late", claim=True)[0], 412)
            self.assertEqual(request(self.p, "kv/seat"), (200, winner))
            self.assertEqual(self.log.read_bytes(), journal)
            self.assertEqual(request(self.p, "revision"), (200, b"1\n"))

    def test_replica_catches_up_across_batches(self):
        with node(self.p, self.log):
            wait_for(self.p, 0)
            with node(self.r, self.copy, self.p):
                self.assertEqual(request(self.p, "kv/a", b"first")[0], 200)
                wait_for(self.r, 1)
                self.assertEqual(request(self.r, "kv/a", b"bad")[0], 405)
            for i in range(70):
                self.assertEqual(request(self.p, "kv/a", bytes([i]))[0], 200)
            with node(self.r, self.copy, self.p):
                wait_for(self.r, 71)
                self.assertEqual(request(self.r, "kv/a"), (200, bytes([69])))
                self.assertEqual(self.copy.read_bytes(), self.log.read_bytes())

    def test_primary_outage(self):
        with node(self.r, self.copy, self.p):
            wait_for(self.r, 0)
            with node(self.p, self.log):
                wait_for(self.p, 0)
                request(self.p, "kv/x", b"before")
                wait_for(self.r, 1)
            self.assertEqual(request(self.r, "kv/x"), (200, b"before"))
            with node(self.p, self.log):
                wait_for(self.p, 1)
                request(self.p, "kv/x", b"after")
                wait_for(self.r, 2)
                self.assertEqual(request(self.r, "kv/x"), (200, b"after"))

    def test_restart_with_partial_record(self):
        with node(self.p, self.log):
            wait_for(self.p, 0)
            request(self.p, "kv/name", b"kept")
        good = self.log.read_bytes()
        self.log.write_bytes(good + b"2 incomplete")
        with node(self.p, self.log):
            wait_for(self.p, 1)
            self.assertEqual(request(self.p, "kv/name"), (200, b"kept"))
            self.assertEqual(self.log.read_bytes(), good)
            self.assertEqual(request(self.p, "kv/name", b"new"), (200, b"2\n"))

    def test_corrupt_complete_record(self):
        self.log.write_bytes(b"1 key YQ== badcrc\n")
        result = subprocess.run(["java", "TwinKV", str(self.p), str(self.log)],
                                capture_output=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Invalid journal entry", result.stderr)

    def test_limits_and_binary_values(self):
        with node(self.p, self.log):
            wait_for(self.p, 0)
            self.assertEqual(request(self.p, "kv/missing")[0], 404)
            self.assertEqual(request(self.p, "changes/5")[0], 409)
            self.assertEqual(request(self.p, "kv/a", b"x" * 65537)[0], 413)
            for data in (b"", bytes(range(256)) * 256):
                self.assertEqual(request(self.p, "kv/a", data)[0], 200)
                self.assertEqual(request(self.p, "kv/a"), (200, data))

    def test_rejects_unsupported_conditional_header_without_mutation(self):
        with node(self.p, self.log):
            wait_for(self.p, 0)
            conn = http.client.HTTPConnection("127.0.0.1", self.p, timeout=10)
            try:
                conn.request("PUT", "/kv/seat", b"Ada",
                             {"If-None-Match": '"version-1"'})
                response = conn.getresponse()
                self.assertEqual(response.status, 400)
                self.assertEqual(response.read(),
                                 b"Only If-None-Match: * is supported\\n")
            finally:
                conn.close()
            self.assertEqual(request(self.p, "revision"), (200, b"0\\n"))
            self.assertEqual(request(self.p, "kv/seat")[0], 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
