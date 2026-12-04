import glob
import os
import subprocess
import tarfile
import time

import db


def snapshot(work):
    os.makedirs(work, exist_ok=True)
    for old in glob.glob(os.path.join(work, "kairo-control-*.tar*")):
        os.remove(old)
    subprocess.run(["kairo", "control", "snapshot", "--out", work], check=True)
    found = sorted(glob.glob(os.path.join(work, "kairo-control-*.tar")))
    if not found:
        raise RuntimeError("kairo control snapshot wrote no tar")
    return found[-1]


def restore(tar_path):
    db.psql(["-c", f"DROP DATABASE IF EXISTS {db.DATABASE}",
             "-c", f"CREATE DATABASE {db.DATABASE} OWNER {db.ROLE} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'"],
            database="postgres")
    env = dict(os.environ, MSYS_NO_PATHCONV="1")
    cmd = ["wslc", "exec", "-i", db.CONTAINER, "pg_restore", "-U", db.ROLE, "-d", db.DATABASE, "--no-owner", "--no-privileges"]
    with tarfile.open(tar_path) as tar:
        member = tar.getmember("kairo.dump")
        src = tar.extractfile(member)
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        while True:
            chunk = src.read(1 << 22)
            if not chunk:
                break
            proc.stdin.write(chunk)
        proc.stdin.close()
        err = proc.stderr.read().decode("utf-8", "replace")
        if proc.wait() != 0:
            raise RuntimeError(f"pg_restore failed: {err[-2000:]}")
    with tarfile.open(tar_path) as tar:
        info = tar.extractfile("SNAPSHOT.txt").read().decode("utf-8", "replace")
    return info


def run(work, keep_tar=False):
    started = time.time()
    tar_path = snapshot(work)
    info = restore(tar_path)
    if not keep_tar:
        os.remove(tar_path)
    return {"snapshot": info.strip(), "seconds": round(time.time() - started)}
