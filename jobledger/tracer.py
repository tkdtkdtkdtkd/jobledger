from __future__ import annotations

import dataclasses
import enum
import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional


TABLES = ("jobs", "job_dependencies", "workers", "job_events")

TABLE_PK = {
    "jobs": ("id",),
    "job_dependencies": ("parent_job_id", "child_job_id"),
    "workers": ("worker_id",),
    "job_events": ("event_id",),
}


def _to_json_value(val: Any, depth: int = 0) -> Any:
    if depth > 5:
        return repr(val)
    if val is None or isinstance(val, (bool, int, float)):
        return val
    if isinstance(val, str):
        return val if len(val) <= 2000 else val[:2000] + "...(truncated)"
    if isinstance(val, enum.Enum):
        return val.value
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).isoformat()
    if isinstance(val, BaseException):
        return f"{type(val).__name__}: {val}"
    if dataclasses.is_dataclass(val) and not isinstance(val, type):
        return {f.name: _to_json_value(getattr(val, f.name), depth + 1) for f in dataclasses.fields(val)}
    if isinstance(val, dict):
        return {str(k): _to_json_value(v, depth + 1) for k, v in list(val.items())[:100]}
    if isinstance(val, (list, tuple)):
        return [_to_json_value(v, depth + 1) for v in val[:100]]
    if isinstance(val, set):
        return sorted((_to_json_value(v, depth + 1) for v in val), key=str)
    return repr(val)


def describe_value(val: Any) -> Dict[str, Any]:
    type_name = type(val).__name__
    size: Optional[int] = None
    size_unit: Optional[str] = None

    if isinstance(val, str):
        size = len(val)
        size_unit = "chars"
    elif isinstance(val, (bytes, bytearray)):
        size = len(val)
        size_unit = "bytes"
    elif isinstance(val, dict):
        size = len(val)
        size_unit = "keys"
    elif isinstance(val, (list, tuple, set)):
        size = len(val)
        size_unit = "items"
    elif dataclasses.is_dataclass(val) and not isinstance(val, type):
        size = len(dataclasses.fields(val))
        size_unit = "fields"

    return {
        "type": type_name,
        "size": size,
        "size_unit": size_unit,
        "value": _to_json_value(val),
    }


def describe_vars(mapping: Optional[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    if not mapping:
        return {}
    return {k: describe_value(v) for k, v in mapping.items()}


def _row_key(table: str, row: Dict[str, Any]) -> str:
    cols = TABLE_PK[table]
    return "|".join(str(row.get(c)) for c in cols)


def _diff_snapshots(
    before: Dict[str, List[Dict[str, Any]]],
    after: Dict[str, List[Dict[str, Any]]],
) -> Dict[str, Any]:
    diff: Dict[str, Any] = {}
    for table in TABLES:
        b_map = {_row_key(table, r): r for r in before.get(table, [])}
        a_map = {_row_key(table, r): r for r in after.get(table, [])}

        inserted = [a_map[k] for k in a_map if k not in b_map]
        deleted = [b_map[k] for k in b_map if k not in a_map]
        updated = []
        for k in a_map:
            if k in b_map and a_map[k] != b_map[k]:
                changed_fields = {}
                for col, new_v in a_map[k].items():
                    old_v = b_map[k].get(col)
                    if old_v != new_v:
                        changed_fields[col] = {"before": old_v, "after": new_v}
                updated.append({
                    "key": k,
                    "before": b_map[k],
                    "after": a_map[k],
                    "changed_fields": changed_fields,
                })

        if inserted or updated or deleted:
            diff[table] = {
                "inserted": inserted,
                "updated": updated,
                "deleted": deleted,
            }
    return diff


class TraceRecorder:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._local = threading.local()
        self._t0_ns = time.perf_counter_ns()
        self.events: List[Dict[str, Any]] = []
        self.db_states: List[Dict[str, List[Dict[str, Any]]]] = [
            {t: [] for t in TABLES}
        ]
        self._current_db_idx = 0

    def _stack(self) -> List[int]:
        if not hasattr(self._local, "stack"):
            self._local.stack = []
        return self._local.stack

    def current_parent_seq(self) -> Optional[int]:
        stack = self._stack()
        return stack[-1] if stack else None

    def _rel_ns(self) -> int:
        return time.perf_counter_ns() - self._t0_ns

    def snapshot_db(self, conn: sqlite3.Connection) -> Dict[str, List[Dict[str, Any]]]:
        state: Dict[str, List[Dict[str, Any]]] = {}
        existing = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        for table in TABLES:
            if table not in existing:
                state[table] = []
                continue
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            state[table] = [dict(r) for r in rows]
        return state

    @contextmanager
    def span(
        self,
        kind: str,
        module: str,
        component: str,
        label: str,
        *,
        variables: Optional[Dict[str, Any]] = None,
        parent_seq: Optional[int] = None,
        location: Optional[str] = None,
    ) -> Iterator[Dict[str, Any]]:
        stack = self._stack()
        effective_parent = stack[-1] if stack else parent_seq
        start_ns = self._rel_ns()
        thread_name = threading.current_thread().name

        with self._lock:
            seq = len(self.events)
            event: Dict[str, Any] = {
                "seq": seq,
                "parent_seq": effective_parent,
                "depth": len(stack) if stack else (1 if parent_seq is not None else 0),
                "kind": kind,
                "module": module,
                "component": component,
                "label": label,
                "location": location,
                "thread_name": thread_name,
                "start_ns": start_ns,
                "end_ns": start_ns,
                "duration_us": 0.0,
                "wall_time": datetime.now(timezone.utc).isoformat(),
                "variables": describe_vars(variables),
                "return_value": None,
                "error": None,
                "branch_info": None,
                "sql_op": None,
                "state_diff": None,
                "db_state_idx": self._current_db_idx,
            }
            self.events.append(event)

        stack.append(seq)
        try:
            yield event
        except BaseException as exc:
            event["error"] = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            stack.pop()
            end_ns = self._rel_ns()
            with self._lock:
                event["end_ns"] = end_ns
                event["duration_us"] = round((end_ns - start_ns) / 1000.0, 2)

    def set_return(self, event: Dict[str, Any], value: Any, extra_vars: Optional[Dict[str, Any]] = None) -> None:
        with self._lock:
            event["return_value"] = describe_value(value)
            if extra_vars:
                event["variables"].update(describe_vars(extra_vars))

    def record_point(
        self,
        kind: str,
        module: str,
        component: str,
        label: str,
        *,
        variables: Optional[Dict[str, Any]] = None,
        branch_info: Optional[Dict[str, Any]] = None,
        location: Optional[str] = None,
        parent_seq: Optional[int] = None,
    ) -> int:
        stack = self._stack()
        effective_parent = stack[-1] if stack else parent_seq
        now_ns = self._rel_ns()
        with self._lock:
            seq = len(self.events)
            self.events.append({
                "seq": seq,
                "parent_seq": effective_parent,
                "depth": len(stack),
                "kind": kind,
                "module": module,
                "component": component,
                "label": label,
                "location": location,
                "thread_name": threading.current_thread().name,
                "start_ns": now_ns,
                "end_ns": now_ns,
                "duration_us": 0.0,
                "wall_time": datetime.now(timezone.utc).isoformat(),
                "variables": describe_vars(variables),
                "return_value": None,
                "error": None,
                "branch_info": branch_info,
                "sql_op": None,
                "state_diff": None,
                "db_state_idx": self._current_db_idx,
            })
            return seq

    def record_sql(
        self,
        *,
        module: str,
        component: str,
        op_type: str,
        table: str,
        sql: str,
        params: Any,
        start_ns: int,
        end_ns: int,
        rowcount: int,
        rows_returned: Optional[List[Dict[str, Any]]] = None,
        conn: Optional[sqlite3.Connection] = None,
        mutated: bool = False,
    ) -> int:
        stack = self._stack()
        effective_parent = stack[-1] if stack else None
        clean_sql = " ".join(sql.split())
        duration_us = round((end_ns - start_ns) / 1000.0, 2)

        with self._lock:
            state_diff = None
            if mutated and conn is not None:
                before = self.db_states[self._current_db_idx]
                after = self.snapshot_db(conn)
                state_diff = _diff_snapshots(before, after)
                if state_diff or op_type == "DDL":
                    self.db_states.append(after)
                    self._current_db_idx = len(self.db_states) - 1

            seq = len(self.events)
            param_list = [_to_json_value(p) for p in params] if params else []
            param_typed = [describe_value(p) for p in params] if params else []
            self.events.append({
                "seq": seq,
                "parent_seq": effective_parent,
                "depth": len(stack),
                "kind": "sql",
                "module": module,
                "component": component,
                "label": f"{op_type} {table} ({rowcount} row{'s' if rowcount != 1 else ''})",
                "location": None,
                "thread_name": threading.current_thread().name,
                "start_ns": start_ns,
                "end_ns": end_ns,
                "duration_us": duration_us,
                "wall_time": datetime.now(timezone.utc).isoformat(),
                "variables": {
                    "params": describe_value(param_list),
                    "rowcount": describe_value(rowcount),
                },
                "return_value": describe_value(rows_returned) if rows_returned is not None else None,
                "error": None,
                "branch_info": None,
                "sql_op": {
                    "op_type": op_type,
                    "table": table,
                    "sql": clean_sql,
                    "params": param_list,
                    "params_typed": param_typed,
                    "rowcount": rowcount,
                    "rows_returned": rows_returned,
                    "duration_us": duration_us,
                },
                "state_diff": state_diff,
                "db_state_idx": self._current_db_idx,
            })
            return seq

    def export(self) -> Dict[str, Any]:
        with self._lock:
            total_ns = self._rel_ns()
            return {
                "total_duration_us": round(total_ns / 1000.0, 2),
                "total_steps": len(self.events),
                "total_db_states": len(self.db_states),
                "events": list(self.events),
                "db_states": list(self.db_states),
            }
