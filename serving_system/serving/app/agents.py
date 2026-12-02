import json
import re
from typing import Any, Optional

import httpx
import trino

from .config import settings
from .gemini_client import gemini_service
from .logging_setup import logger
from .metadata_catalog import metadata_catalog
from .metrics import AGENT_CALLS_TOTAL, GUARDRAIL_BLOCKS_TOTAL
from .pixel_rag import pixel_rag

ROLE_DEFINITIONS: dict[str, dict[str, Any]] = {
    "user": {
        "label": "Người dùng thường (Data)",
        "description": "Truy vấn dữ liệu doanh thu/KPI qua Superset (Gamma) và Trino Gold (chỉ SELECT gold).",
        "allowed_agents": ["data", "pixel_rag"],
        "default_agent": "data",
        "allowed_tools": [
            "superset_list_resources",
            "superset_execute_sql",
            "trino_query_gold",
            "pixel_rag_search",
        ],
    },
    "catalog": {
        "label": "BA / DA / DS (Catalog)",
        "description": "Tra cứu bảng, mô tả cột, owner, tags và lineage trên OpenMetadata (Data Consumer).",
        "allowed_agents": ["catalog", "pixel_rag"],
        "default_agent": "catalog",
        "allowed_tools": [
            "openmetadata_search_tables",
            "openmetadata_table_detail",
            "openmetadata_lineage",
            "pixel_rag_search",
        ],
    },
    "ops": {
        "label": "Quản trị / Vận hành (Ops)",
        "description": "Giám sát Prometheus, log Elasticsearch (logs-docker-*), Airflow DAG runs và nhật ký nạp ops.",
        "allowed_agents": ["ops", "catalog", "pixel_rag"],
        "default_agent": "ops",
        "allowed_tools": [
            "prometheus_query",
            "prometheus_targets",
            "elasticsearch_search_logs",
            "airflow_list_dag_runs",
            "trino_query_ops",
            "openmetadata_search_tables",
            "openmetadata_table_detail",
            "openmetadata_lineage",
            "pixel_rag_search",
        ],
    },
}

FORBIDDEN_SQL_RE = re.compile(
    r"\b(DROP|DELETE|INSERT|UPDATE|ALTER|CREATE|REPLACE|GRANT|REVOKE|TRUNCATE|MERGE|CALL|EXECUTE|ATTACH|DETACH)\b",
    re.IGNORECASE,
)
ALLOWED_SQL_START_RE = re.compile(r"^\s*(SELECT|WITH|SHOW|DESCRIBE)\b", re.IGNORECASE)
FORBIDDEN_GOLD_SCHEMA_RE = re.compile(r"\b(bronze|silver|ops)\s*\.", re.IGNORECASE)


def validate_readonly_sql(sql: str, scope: str) -> tuple[bool, str]:
    cleaned = (sql or "").strip().rstrip(";")
    if not cleaned:
        return False, "Empty SQL query"
    if ";" in cleaned:
        return False, "Multiple SQL statements are not allowed"
    if not ALLOWED_SQL_START_RE.match(cleaned):
        return False, "Only read-only SELECT/WITH/SHOW/DESCRIBE queries are permitted"
    if FORBIDDEN_SQL_RE.search(cleaned):
        return False, "DDL/DML keywords are blocked by guardrail"
    if scope == "gold" and FORBIDDEN_GOLD_SCHEMA_RE.search(cleaned):
        return False, "Role `serving_user` is restricted to `gold` schema only (bronze/silver/ops denied)"
    return True, cleaned


def _ensure_limit(sql: str, limit: int = 50) -> str:
    upper = sql.upper()
    if upper.lstrip().startswith(("SELECT", "WITH")) and " LIMIT " not in upper:
        return f"{sql}\nLIMIT {limit}"
    return sql


class MultiAgentOrchestrator:
    """Role-based Multi-Agent Gateway matching BigHouse §3.4 (Catalog, Ops, Data, PixelRAG)."""

    def list_roles(self) -> list[dict[str, Any]]:
        return [
            {
                "id": role_id,
                "label": cfg["label"],
                "description": cfg["description"],
                "allowed_agents": cfg["allowed_agents"],
                "allowed_tools": cfg["allowed_tools"],
            }
            for role_id, cfg in ROLE_DEFINITIONS.items()
        ]

    def resolve_agent(self, user_role: str, requested_agent: str, message: str) -> tuple[bool, str, Optional[str]]:
        role_cfg = ROLE_DEFINITIONS.get(user_role)
        if not role_cfg:
            GUARDRAIL_BLOCKS_TOTAL.labels(role=user_role, reason="unknown_role").inc()
            return False, "blocked", f"Vai trò `{user_role}` không hợp lệ."

        allowed = role_cfg["allowed_agents"]
        if requested_agent and requested_agent != "auto":
            if requested_agent not in allowed:
                GUARDRAIL_BLOCKS_TOTAL.labels(role=user_role, reason="agent_not_permitted").inc()
                return (
                    False,
                    requested_agent,
                    f"Guardrail chặn: Vai trò `{role_cfg['label']}` không có quyền dùng agent `{requested_agent}` "
                    f"(chỉ được phép: {', '.join(allowed)}).",
                )
            return True, requested_agent, None

        # Auto route within allowed agents
        q = (message or "").lower()
        ops_kw = ("lỗi", "error", "log", "airflow", "dag", "prometheus", "cpu", "ram", "chậm", "ingest_log", "service", "container", "target")
        cat_kw = ("openmetadata", "catalog", "lineage", "nguồn", "cột", "schema", "bảng nào", "owner", "tag", "metadata")
        data_kw = ("doanh thu", "revenue", "top", "tuần", "ngày", "gold", "superset", "bi", "chart", "dashboard", "xu hướng", "số lượng", "select ")

        if any(k in q for k in ops_kw) and "ops" in allowed:
            return True, "ops", None
        if any(k in q for k in cat_kw) and "catalog" in allowed:
            return True, "catalog", None
        if any(k in q for k in data_kw) and "data" in allowed:
            return True, "data", None
        return True, role_cfg["default_agent"], None

    def run_agent_tools(
        self,
        user_role: str,
        agent_name: str,
        model: str,
        message: str,
    ) -> list[dict[str, Any]]:
        role_cfg = ROLE_DEFINITIONS[user_role]
        allowed_tools = set(role_cfg["allowed_tools"])
        declarations = self._tool_declarations_for(agent_name, allowed_tools)

        def executor(tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
            if tool_name not in allowed_tools:
                GUARDRAIL_BLOCKS_TOTAL.labels(role=user_role, reason="tool_not_permitted").inc()
                AGENT_CALLS_TOTAL.labels(agent=agent_name, tool=tool_name, status="blocked").inc()
                return {"error": f"Guardrail blocked tool `{tool_name}` for role `{user_role}`"}
            try:
                res = self._dispatch_tool(tool_name, args)
                status = "error" if "error" in res else "ok"
                AGENT_CALLS_TOTAL.labels(agent=agent_name, tool=tool_name, status=status).inc()
                return res
            except Exception as exc:
                AGENT_CALLS_TOTAL.labels(agent=agent_name, tool=tool_name, status="error").inc()
                return {"error": str(exc)}

        if agent_name == "pixel_rag":
            return []

        system_inst = self._planner_prompt(user_role, agent_name)
        traces = gemini_service.run_tool_planning(
            model=model,
            system_instruction=system_inst,
            user_prompt=message,
            tool_declarations=declarations,
            tool_executor=executor,
            max_rounds=4,
        )

        # Fallback probe if GEMINI_API_KEY is unset or planner returned 0 tool calls for an infra agent
        if not traces and declarations:
            default_tool, default_args = self._default_probe_for(agent_name, message)
            if default_tool in allowed_tools:
                traces.append({"tool": default_tool, "args": default_args, "result": executor(default_tool, default_args)})

        return traces

    def _default_probe_for(self, agent_name: str, message: str) -> tuple[str, dict[str, Any]]:
        if agent_name == "catalog":
            return "openmetadata_search_tables", {"query": "*", "limit": 10}
        if agent_name == "ops":
            q = message.lower()
            if "log" in q or "error" in q or "lỗi" in q:
                return "elasticsearch_search_logs", {"query": "ERROR", "limit": 15}
            if "dag" in q or "airflow" in q:
                return "airflow_list_dag_runs", {"limit": 10}
            if "ingest" in q:
                return "trino_query_ops", {"sql": "SELECT table_key, mode, status, row_count, finished_at FROM ops.public.ingest_log ORDER BY finished_at DESC LIMIT 20"}
            return "prometheus_targets", {}
        if agent_name == "data":
            return "trino_query_gold", {"sql": "SHOW TABLES FROM iceberg.gold"}
        return "pixel_rag_search", {"query": message, "top_k": 4}

    @staticmethod
    def _planner_prompt(user_role: str, agent_name: str) -> str:
        return (
            f"You are the `{agent_name}` agent of the BigHouse Lakehouse serving system acting for role `{user_role}`.\n"
            "Call the relevant read-only tools to gather live facts from the Lakehouse infrastructure before answering.\n"
            "- For Catalog: search OpenMetadata tables, inspect columns/tags, and trace lineage.\n"
            "- For Ops: check Prometheus targets/metrics, Airflow DAG runs, Elasticsearch logs (`logs-docker-*`), or Trino `ops` schema (`ops.public.ingest_log`).\n"
            "- For Data: inspect Superset approved charts/datasets first or query `iceberg.gold.*` via Trino (`SHOW TABLES FROM iceberg.gold`, then `SELECT ... LIMIT 50`).\n"
            "Never attempt writes, DDL, or queries outside the permitted catalog/schema."
        )

    @staticmethod
    def _tool_declarations_for(agent_name: str, allowed_tools: set[str]) -> list[dict[str, Any]]:
        catalog_tools = [
            {
                "name": "openmetadata_search_tables",
                "description": "Search tables in OpenMetadata catalog by keyword or '*' to list tables.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING", "description": "Search query or '*'"},
                        "limit": {"type": "INTEGER", "description": "Max tables to return"},
                    },
                    "required": ["query"],
                },
            },
            {
                "name": "openmetadata_table_detail",
                "description": "Get columns, tags, owners, and description for a table FQN in OpenMetadata.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"fqn": {"type": "STRING", "description": "Fully qualified table name"}},
                    "required": ["fqn"],
                },
            },
            {
                "name": "openmetadata_lineage",
                "description": "Get upstream and downstream lineage graph for a table FQN in OpenMetadata.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"fqn": {"type": "STRING", "description": "Fully qualified table name"}},
                    "required": ["fqn"],
                },
            },
        ]
        ops_tools = [
            {
                "name": "prometheus_query",
                "description": "Run a read-only PromQL instant query against Prometheus.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"promql": {"type": "STRING", "description": "PromQL expression"}},
                    "required": ["promql"],
                },
            },
            {
                "name": "prometheus_targets",
                "description": "List Prometheus scrape targets and their health status.",
                "parameters": {"type": "OBJECT", "properties": {}},
            },
            {
                "name": "elasticsearch_search_logs",
                "description": "Search container logs in Elasticsearch index `logs-docker-*` (last 24h).",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING", "description": "Lucene query string, e.g. 'ERROR' or 'service.name:trino'"},
                        "limit": {"type": "INTEGER", "description": "Max log lines"},
                    },
                    "required": ["query"],
                },
            },
            {
                "name": "airflow_list_dag_runs",
                "description": "List recent Airflow DAGs and DAG runs via Airflow REST API v2 (Viewer).",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"limit": {"type": "INTEGER", "description": "Max DAGs/runs to fetch"}},
                },
            },
            {
                "name": "trino_query_ops",
                "description": "Run read-only SELECT SQL on Trino `ops` catalog (e.g. `ops.public.ingest_log`, `ops.public.ingest_checkpoint`).",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"sql": {"type": "STRING", "description": "Read-only SELECT SQL on ops catalog"}},
                    "required": ["sql"],
                },
            },
        ]
        data_tools = [
            {
                "name": "superset_list_resources",
                "description": "List approved datasets, charts, and dashboards visible to `serving_user` in Superset.",
                "parameters": {"type": "OBJECT", "properties": {}},
            },
            {
                "name": "superset_execute_sql",
                "description": "Execute read-only SELECT SQL on `gold` via Superset SQL Lab API (`serving_user`).",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"sql": {"type": "STRING", "description": "Read-only SELECT SQL on gold"}},
                    "required": ["sql"],
                },
            },
            {
                "name": "trino_query_gold",
                "description": "Execute read-only SELECT/SHOW SQL on `iceberg.gold` via Trino (`serving_user`).",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"sql": {"type": "STRING", "description": "Read-only SQL on iceberg.gold"}},
                    "required": ["sql"],
                },
            },
        ]
        rag_tool = [
            {
                "name": "pixel_rag_search",
                "description": "Search indexed multimodal documents, diagrams, and synced Gold summaries in pgvector.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING"},
                        "top_k": {"type": "INTEGER"},
                    },
                    "required": ["query"],
                },
            }
        ]

        pool_map = {
            "catalog": catalog_tools + rag_tool,
            "ops": ops_tools + catalog_tools + rag_tool,
            "data": data_tools + rag_tool,
        }
        return [t for t in pool_map.get(agent_name, rag_tool) if t["name"] in allowed_tools]

    def _dispatch_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "openmetadata_search_tables":
            return metadata_catalog.search_openmetadata_tables(
                query=str(args.get("query", "*")),
                limit=int(args.get("limit", 15)),
            )
        if name == "openmetadata_table_detail":
            return metadata_catalog.get_openmetadata_table_detail(str(args.get("fqn", "")))
        if name == "openmetadata_lineage":
            return metadata_catalog.get_openmetadata_lineage(str(args.get("fqn", "")))
        if name == "prometheus_query":
            return self._prometheus_query(str(args.get("promql", "up")))
        if name == "prometheus_targets":
            return self._prometheus_targets()
        if name == "elasticsearch_search_logs":
            return self._es_search_logs(str(args.get("query", "*")), int(args.get("limit", 20)))
        if name == "airflow_list_dag_runs":
            return self._airflow_list_dag_runs(int(args.get("limit", 15)))
        if name == "trino_query_ops":
            return self._trino_query(
                sql=str(args.get("sql", "")),
                scope="ops",
                user=settings.trino_serving_ops_user,
                password=settings.trino_serving_ops_password,
                catalog="ops",
                schema="public",
            )
        if name == "trino_query_gold":
            return self._trino_query(
                sql=str(args.get("sql", "")),
                scope="gold",
                user=settings.trino_serving_user,
                password=settings.trino_serving_user_password,
                catalog="iceberg",
                schema="gold",
            )
        if name == "superset_list_resources":
            return self._superset_list_resources()
        if name == "superset_execute_sql":
            return self._superset_execute_sql(str(args.get("sql", "")))
        if name == "pixel_rag_search":
            hits = pixel_rag.search(query=str(args.get("query", "")), top_k=int(args.get("top_k", 4)))
            return {"matches": hits}
        return {"error": f"Unknown tool: {name}"}

    # --- Concrete Read-Only Infrastructure Connectors ---
    def _prometheus_query(self, promql: str) -> dict[str, Any]:
        with httpx.Client(timeout=8.0) as client:
            r = client.get(f"{settings.prometheus_url.rstrip('/')}/api/v1/query", params={"query": promql})
            if r.status_code != 200:
                return {"error": f"Prometheus HTTP {r.status_code}: {r.text[:250]}"}
            data = r.json().get("data", {})
            return {"resultType": data.get("resultType"), "result": (data.get("result") or [])[:30]}

    def _prometheus_targets(self) -> dict[str, Any]:
        with httpx.Client(timeout=8.0) as client:
            r = client.get(f"{settings.prometheus_url.rstrip('/')}/api/v1/targets")
            if r.status_code != 200:
                return {"error": f"Prometheus HTTP {r.status_code}"}
            targets = r.json().get("data", {}).get("activeTargets", [])
            summary = [
                {
                    "job": t.get("labels", {}).get("job"),
                    "instance": t.get("labels", {}).get("instance"),
                    "health": t.get("health"),
                    "lastError": t.get("lastError", ""),
                }
                for t in targets
            ]
            return {"active_targets": summary}

    def _es_search_logs(self, query: str, limit: int = 20) -> dict[str, Any]:
        auth = (settings.es_serving_ops_user, settings.es_serving_ops_password)
        body = {
            "size": min(max(limit, 1), 50),
            "sort": [{"@timestamp": {"order": "desc"}}],
            "query": {
                "bool": {
                    "must": [{"query_string": {"query": query or "*", "default_field": "message"}}],
                    "filter": [{"range": {"@timestamp": {"gte": "now-24h"}}}],
                }
            },
            "_source": ["@timestamp", "service.name", "container.name", "log.level", "message"],
        }
        with httpx.Client(timeout=8.0) as client:
            r = client.post(
                f"{settings.elasticsearch_url.rstrip('/')}/logs-docker-*/_search",
                auth=auth,
                json=body,
            )
            if r.status_code != 200:
                return {"error": f"Elasticsearch HTTP {r.status_code}: {r.text[:300]}"}
            hits = r.json().get("hits", {}).get("hits", [])
            logs = [h.get("_source", {}) for h in hits]
            return {"count": len(logs), "logs": logs}

    def _airflow_list_dag_runs(self, limit: int = 15) -> dict[str, Any]:
        base = settings.airflow_url.rstrip("/")
        with httpx.Client(timeout=8.0) as client:
            headers: dict[str, str] = {}
            tok_resp = client.post(
                f"{base}/auth/token",
                json={
                    "username": settings.airflow_serving_ops_user,
                    "password": settings.airflow_serving_ops_password,
                },
            )
            if tok_resp.status_code in (200, 201):
                token = tok_resp.json().get("access_token")
                if token:
                    headers["Authorization"] = f"Bearer {token}"

            kwargs: dict[str, Any] = {"headers": headers} if headers else {
                "auth": (settings.airflow_serving_ops_user, settings.airflow_serving_ops_password)
            }
            dags_r = client.get(f"{base}/api/v2/dags", params={"limit": limit}, **kwargs)
            runs_r = client.get(
                f"{base}/api/v2/dags/~/dagRuns",
                params={"limit": limit, "order_by": "-logical_date"},
                **kwargs,
            )
            if dags_r.status_code >= 400 and runs_r.status_code >= 400:
                return {"error": f"Airflow API HTTP {dags_r.status_code}: {dags_r.text[:250]}"}
            dags = [
                {"dag_id": d.get("dag_id"), "is_paused": d.get("is_paused"), "owners": d.get("owners")}
                for d in (dags_r.json().get("dags", []) if dags_r.status_code == 200 else [])
            ]
            runs = [
                {
                    "dag_id": dr.get("dag_id"),
                    "dag_run_id": dr.get("dag_run_id"),
                    "state": dr.get("state"),
                    "logical_date": dr.get("logical_date"),
                }
                for dr in (runs_r.json().get("dag_runs", []) if runs_r.status_code == 200 else [])
            ]
            return {"dags": dags, "recent_runs": runs}

    def _trino_query(
        self,
        sql: str,
        scope: str,
        user: str,
        password: str,
        catalog: str,
        schema: str,
    ) -> dict[str, Any]:
        ok, cleaned_or_err = validate_readonly_sql(sql, scope=scope)
        if not ok:
            GUARDRAIL_BLOCKS_TOTAL.labels(role=user, reason="sql_guardrail").inc()
            return {"error": f"SQL Guardrail blocked: {cleaned_or_err}"}

        safe_sql = _ensure_limit(cleaned_or_err, limit=50)
        auth = trino.auth.BasicAuthentication(user, password) if password else None
        conn = trino.dbapi.connect(
            host=settings.trino_host,
            port=settings.trino_port,
            user=user,
            catalog=catalog,
            schema=schema,
            http_scheme="https",
            verify=False,
            auth=auth,
            request_timeout=15.0,
        )
        try:
            cur = conn.cursor()
            cur.execute(safe_sql)
            cols = [d[0] for d in (cur.description or [])]
            rows = [dict(zip(cols, [str(v) if v is not None else None for v in r])) for r in cur.fetchall()[:50]]
            return {"sql": safe_sql, "columns": cols, "row_count": len(rows), "rows": rows}
        finally:
            conn.close()

    def _superset_login(self, client: httpx.Client) -> dict[str, str]:
        base = settings.superset_url.rstrip("/")
        login_r = client.post(
            f"{base}/api/v1/security/login",
            json={
                "username": settings.superset_serving_user,
                "password": settings.superset_serving_user_password,
                "provider": "db",
            },
        )
        login_r.raise_for_status()
        token = login_r.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}
        csrf_r = client.get(f"{base}/api/v1/security/csrf_token/", headers=headers)
        if csrf_r.status_code == 200:
            headers["X-CSRFToken"] = csrf_r.json().get("result", "")
        return headers

    def _superset_list_resources(self) -> dict[str, Any]:
        base = settings.superset_url.rstrip("/")
        with httpx.Client(timeout=10.0) as client:
            headers = self._superset_login(client)
            ds_r = client.get(f"{base}/api/v1/dataset/", headers=headers)
            ch_r = client.get(f"{base}/api/v1/chart/", headers=headers)
            db_r = client.get(f"{base}/api/v1/dashboard/", headers=headers)
            return {
                "datasets": [
                    {"id": d.get("id"), "table_name": d.get("table_name"), "schema": d.get("schema")}
                    for d in (ds_r.json().get("result", []) if ds_r.status_code == 200 else [])
                ],
                "charts": [
                    {"id": c.get("id"), "slice_name": c.get("slice_name"), "viz_type": c.get("viz_type")}
                    for c in (ch_r.json().get("result", []) if ch_r.status_code == 200 else [])
                ],
                "dashboards": [
                    {"id": b.get("id"), "dashboard_title": b.get("dashboard_title"), "published": b.get("published")}
                    for b in (db_r.json().get("result", []) if db_r.status_code == 200 else [])
                ],
            }

    def _superset_execute_sql(self, sql: str) -> dict[str, Any]:
        ok, cleaned_or_err = validate_readonly_sql(sql, scope="gold")
        if not ok:
            GUARDRAIL_BLOCKS_TOTAL.labels(role="serving_user", reason="sql_guardrail").inc()
            return {"error": f"SQL Guardrail blocked: {cleaned_or_err}"}

        safe_sql = _ensure_limit(cleaned_or_err, limit=50)
        base = settings.superset_url.rstrip("/")
        with httpx.Client(timeout=15.0) as client:
            headers = self._superset_login(client)
            r = client.post(
                f"{base}/api/v1/sqllab/execute/",
                headers=headers,
                json={"database_id": 1, "sql": safe_sql, "runAsync": False},
            )
            if r.status_code != 200:
                return {"error": f"Superset HTTP {r.status_code}: {r.text[:300]}"}
            payload = r.json()
            return {
                "sql": safe_sql,
                "columns": [c.get("name") for c in payload.get("columns", [])],
                "rows": (payload.get("data") or [])[:50],
            }

    # --- Health checks for Ops dependencies ---
    @staticmethod
    def check_prometheus() -> bool:
        try:
            with httpx.Client(timeout=2.0) as client:
                return client.get(f"{settings.prometheus_url.rstrip('/')}/-/ready").status_code == 200
        except Exception:
            return False

    @staticmethod
    def check_elasticsearch() -> bool:
        try:
            with httpx.Client(timeout=2.0) as client:
                r = client.get(
                    f"{settings.elasticsearch_url.rstrip('/')}/_cluster/health",
                    auth=(settings.es_serving_ops_user, settings.es_serving_ops_password),
                )
                return r.status_code in (200, 401)
        except Exception:
            return False

    @staticmethod
    def check_airflow() -> bool:
        try:
            with httpx.Client(timeout=2.0) as client:
                return client.get(f"{settings.airflow_url.rstrip('/')}/api/v2/monitor/health").status_code == 200
        except Exception:
            return False

    @staticmethod
    def check_superset() -> bool:
        try:
            with httpx.Client(timeout=2.0) as client:
                return client.get(f"{settings.superset_url.rstrip('/')}/health").status_code == 200
        except Exception:
            return False


agent_orchestrator = MultiAgentOrchestrator()

