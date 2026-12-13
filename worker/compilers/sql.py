import os
import subprocess
import json
import logging
import math
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

logger = logging.getLogger("esit.worker")

MAX_QUERY_BYTES, MAX_OUTPUT_BYTES, MAX_ROWS = 64 * 1024, 1024 * 1024, 10000
ORDERED_RESULTS = False
ALLOWED_FUNCTIONS = {
    "abs", "avg", "char", "coalesce", "concat",
    "concat_ws", "count", "cume_dist", "dense_rank",
    "first_value", "glob", "group_concat", "hex",
    "ifnull", "iif", "instr", "lag", "last_value",
    "lead", "length", "like", "likelihood", "likely",
    "lower", "ltrim", "max", "min", "nth_value",
    "ntile", "nullif", "octet_length", "percent_rank",
    "printf", "quote", "rank", "replace", "round",
    "row_number", "rtrim", "sign", "string_agg",
    "substr", "substring", "sum", "total", "trim",
    "typeof", "unicode", "unlikely", "upper", "zeroblob"
}

class ResourceLimit(Exception):
    pass

def authorizer(action, arg1, arg2, database, source):
    allowed = (
        action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_RECURSIVE)
        or (action == sqlite3.SQLITE_READ and database in ("main", None))
        or (action == sqlite3.SQLITE_FUNCTION and (arg2 or "").lower() in ALLOWED_FUNCTIONS)
    )
    return sqlite3.SQLITE_OK if allowed else sqlite3.SQLITE_DENY
    

def evaluate_query(database_path, query_path, timeout):
    with open(query_path, "rb") as file:
        raw = file.read(MAX_QUERY_BYTES + 1)
    if len(raw) > MAX_QUERY_BYTES:
        raise ResourceLimit("Query too large")

    deadline = time.monotonic() + timeout
    uri = Path(database_path).as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
        db.setconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE, True)
        db.setconfig(sqlite3.SQLITE_DBCONFIG_TRUSTED_SCHEMA, False)
        db.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, False)
        db.execute("PRAGMA query_only = ON")
        db.execute("PRAGMA temp_store = MEMORY")

        for limit, value in (
            (sqlite3.SQLITE_LIMIT_ATTACHED, 0),
            (sqlite3.SQLITE_LIMIT_SQL_LENGTH, MAX_QUERY_BYTES),
            (sqlite3.SQLITE_LIMIT_LENGTH, 256 * 1024),
            (sqlite3.SQLITE_LIMIT_COLUMN, 100),
            (sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 100),
            (sqlite3.SQLITE_LIMIT_COMPOUND_SELECT, 50),
            (sqlite3.SQLITE_LIMIT_VDBE_OP, 100_000),
        ):
            db.setlimit(limit, value)

        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        db.set_authorizer(authorizer)

        cursor = db.execute(raw.decode("utf-8"))
        if cursor.description is None:
            raise ValueError("Expected a result set")

        prefix = '{"columns":%d,"rows":[' % len(cursor.description)
        rows, size = [], len(prefix) + 3

        for row in cursor:
            if len(rows) >= MAX_ROWS or time.monotonic() >= deadline:
                raise ResourceLimit("Row or time limit exceeded")

            values = []

            for v in row:
                if isinstance(v, bytes):
                    values.append({"blob_hex": v.hex()})
                else:
                    values.append(v)

            encoded = json.dumps(
                values,
                ensure_ascii=True, allow_nan=False, separators=(",", ":"),
            )

            size += len(encoded) + bool(rows)
            if size > MAX_OUTPUT_BYTES:
                raise ResourceLimit("Output too large")
            rows.append(encoded)

        if not ORDERED_RESULTS:
            rows.sort()
        if time.monotonic() >= deadline:
            raise ResourceLimit("Time limit exceeded")
        sys.stdout.buffer.write((prefix + ",".join(rows) + "]}\n").encode("ascii"))



def runner():
    try:
        database, query, timeout = sys.argv[1:]
        timeout = float(timeout)
    except ValueError:
        return 255

    if not math.isfinite(timeout) or timeout <= 0:
        return 255

    try:
        evaluate_query(database, query, timeout)
        return 0
    except (ResourceLimit, MemoryError):
        return 137
    except (ValueError, sqlite3.ProgrammingError):
        return 1
    except sqlite3.Error as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        if code in (sqlite3.SQLITE_INTERRUPT, sqlite3.SQLITE_NOMEM,
                    sqlite3.SQLITE_TOOBIG, sqlite3.SQLITE_FULL):
            return 137
        if code in (sqlite3.SQLITE_ERROR, sqlite3.SQLITE_AUTH,
                    sqlite3.SQLITE_CONSTRAINT, sqlite3.SQLITE_RANGE,
                    sqlite3.SQLITE_MISMATCH, sqlite3.SQLITE_READONLY):
            return 1
        return 255
    except Exception:
        return 255


def run(submission):
    if len(submission.tests) != 1:
        logger.error("SQLite problems requires exactly one test")
        return "fail"

    try:
        if submission.submission_type != "testing":
            root_dir = os.path.abspath(
                str(os.path.dirname(os.path.realpath(__file__)))
                + "/../solutions/"
                + str(submission.submission_id)
            )
            database_dir = os.path.abspath(
                str(os.path.dirname(os.path.realpath(__file__)))
                + "/../inout/"
                + str(submission.problem_id)
                + "/sqlite"
            )
        else:
            root_dir = os.path.abspath(
                str(os.path.dirname(os.path.realpath(__file__))) + "/../tests/tmp/0"
            )
            database_dir = os.path.abspath(
                str(os.path.dirname(os.path.realpath(__file__)))
                + "/../tests/tmp/0-inout/sqlite"
            )
        code_file = root_dir + "/code/" + str(submission.submission_id) + ".sql"
        output_dir = root_dir + "/output"
        time_dir = root_dir + "/time"
        misc_dir = root_dir + "/misc"

    except Exception as e:
        logger.exception("A compiler exception occured - " + str(e))
        return "fail"

    logger.info(
        "Testing submission "
        + str(submission.submission_id)
    )

    turn = submission.tests[0]

    debug_file = misc_dir + "/debug-run-" + str(turn.TEST_ID) + ".log"
    output_file = output_dir + "/" + str(turn.TEST_ID) + ".log"
    time_file = time_dir + "/" + str(turn.TEST_ID) + ".log"
    database_file = database_dir + "/" + str(turn.TEST_ID) + ".sqlite"

    try:
        with open(output_file, "wb") as outputfile, open(debug_file, "wb") as debugfile:
            quest = subprocess.run(
                [
                    "/usr/bin/time",
                    "-f",
                    "\t%U",
                    "-o",
                    time_file,
                    "nsjail",
                    "--config",
                    os.path.abspath(
                        str(os.path.dirname(os.path.realpath(__file__)))
                        + "/../sandboxing/policy/sqlexecpolicy-run.cfg"
                    ),
                    "-T",
                    root_dir,
                    "-B",
                    root_dir + "/misc",
                    "-R",
                    code_file,
                    "-R", f"{Path(__file__).resolve()}:/sql.py",
                    "-R", f"{database_file}:/database.sqlite",
                    "--cwd",
                    root_dir,
                    "--time_limit",
                    str(math.ceil(turn.max_time)),
                    "--rlimit_as",
                    str(turn.max_memory),
                    "--",
                    "/usr/local/bin/python3",
                    "-I", "-S", "-B",
                    "/sql.py",
                    "/database.sqlite", 
                    code_file,
                    str(turn.max_time)
                ],
                stdin=subprocess.DEVNULL,
                stdout=outputfile,
                stderr=debugfile
            )
            
        if submission.submission_type == "testing":
            with open(output_file, "r", encoding="utf-8", errors="replace") as outputfile:
                turn.result = outputfile.read()
        turn.returncode = quest.returncode

    except Exception as e:
        turn.result = ""
        turn.returncode = 255
        logger.exception(f"An exception occurred.")

    return "success"


if __name__ == "__main__":
    sys.exit(runner())