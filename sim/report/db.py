import json
import os
import subprocess

CONTAINER = os.environ.get("KAIRO_REPORT_PG_CONTAINER", "kairo-dev-pg")
DATABASE = os.environ.get("KAIRO_REPORT_DATABASE", "kairo_report")
ROLE = os.environ.get("KAIRO_REPORT_PG_ROLE", "kairo")


def psql(args, sql=None, database=None, stdin=None):
    env = dict(os.environ, MSYS_NO_PATHCONV="1")
    cmd = ["wslc", "exec", "-i", CONTAINER, "psql", "-U", ROLE, "-d", database or DATABASE, "-At", "-v", "ON_ERROR_STOP=1"] + args
    out = subprocess.run(cmd, input=sql, capture_output=True, text=True, encoding="utf-8", env=env)
    if out.returncode != 0:
        raise RuntimeError(f"psql failed: {out.stderr.strip()[:2000]}")
    return out.stdout


def rows(sql):
    text = psql([], sql=f"select coalesce(json_agg(x), '[]'::json) from ({sql}) x;").strip()
    return json.loads(text) if text else []


def value(sql):
    text = psql([], sql=sql + ";").strip()
    return text
