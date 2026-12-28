"""Read-only Trino iceberg.gold connector for the BigHouse Data Agent."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
from decimal import Decimal
import re
from typing import Any

import trino
from trino.auth import BasicAuthentication
import urllib3

from chat.config import Settings
from chat.connectors.ops_logs import redact_secrets

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_COMMENT_LINE_RE = re.compile(r"--[^\n]*")
_COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.S)
_FORBIDDEN_SQL_RE = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|"
    r"call|execute|prepare|deallocate|set|reset|use|analyze|refresh|vacuum|"
    r"explain|show\s+grants|system\.)\b",
    re.I,
)
_FORBIDDEN_SCHEMA_RE = re.compile(
    r"\b(bronze|silver|ops|tpch|dev_[a-z0-9_]+|information_schema)\s*\.",
    re.I,
)

TOPIC_DESCRIPTIONS: dict[str, str] = {
    "sales": "Doanh thu, đơn hàng, AOV, danh mục và sản phẩm theo ngày/tháng (4 thị trường BR/UK/VN/US).",
    "ops": "SLA giao hàng, tỷ lệ giao trễ, scorecard người bán, vòng đời đơn và trả hàng.",
    "cx": "Cảm xúc review (4.68M dòng), chủ đề phàn nàn, tác động giao trễ tới rating và ticket CSKH.",
    "funnel": "Phễu chuyển đổi phiên, từ khóa tìm kiếm (kể cả không có kết quả) và hiệu quả sản phẩm.",
    "journey": "Hồ sơ khách 360 độ, dòng thời gian khách hàng và hành trình tới mua hàng.",
    "ml": "Lịch sử huấn luyện & chỉ số mô hình M1–M6, điểm dự đoán mua hàng M5 và feature importance.",
    "reco": "Tương tác người dùng, top gợi ý cá nhân hóa (ALS) và sản phẩm tương tự.",
    "dq": "Chất lượng dữ liệu hằng ngày, độ tươi bảng, đối soát và lỗi giả lập vs phát hiện.",
    "search": "Tài liệu sản phẩm (giá USD, rating, mô tả) và kho câu hỏi/trả lời CSKH Bitext.",
}


def _serialize_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return round(value, 6)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_serialize_value(v) for v in value[:12]]
    if isinstance(value, dict):
        return {str(k): _serialize_value(v) for k, v in list(value.items())[:20]}
    if isinstance(value, str):
        return redact_secrets(value, max_len=320)
    return redact_secrets(str(value), max_len=320)


def validate_gold_sql(raw_sql: str) -> tuple[str | None, str | None]:
    """Validate read-only SELECT/WITH query targeting iceberg.gold only."""
    sql = (raw_sql or "").strip()
    if not sql:
        return None, "Câu SQL rỗng."
    # Strip trailing semicolon only; reject multiple statements.
    sql = sql.rstrip().rstrip(";").strip()
    stripped = _COMMENT_BLOCK_RE.sub(" ", _COMMENT_LINE_RE.sub(" ", sql)).strip()
    if ";" in stripped:
        return None, "Chỉ cho phép 1 câu truy vấn SELECT duy nhất."
    # Remove single-quoted string literals before keyword checks to avoid false positives.
    no_strings = re.sub(r"'(?:''|[^'])*'", "''", stripped)
    first_word = no_strings.split(None, 1)[0].lower() if no_strings else ""
    if first_word not in {"select", "with"}:
        return None, "Chỉ cho phép câu lệnh SELECT hoặc WITH (chỉ đọc)."
    if _FORBIDDEN_SQL_RE.search(no_strings):
        return None, "Từ khóa SQL không được phép trong chế độ chỉ đọc."
    if _FORBIDDEN_SCHEMA_RE.search(no_strings):
        return None, "Chỉ được truy vấn các bảng trong schema iceberg.gold."
    return sql, None


class TrinoGoldClient:
    """Async read-only Trino client scoped to iceberg.gold via serving_user."""

    def __init__(self, settings: Settings) -> None:
        self._host = settings.trino_host
        self._port = settings.trino_port
        self._user = settings.trino_gold_user
        self._password = settings.trino_gold_password
        self._verify = settings.trino_verify_ssl
        self._timeout = max(settings.http_timeout_seconds, 20.0)

    def _query_sync(self, sql: str, params: list[Any] | None = None, max_rows: int = 50) -> tuple[list[str], list[dict[str, Any]]]:
        conn = trino.dbapi.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            http_scheme="https",
            auth=BasicAuthentication(self._user, self._password),
            verify=self._verify,
            catalog="iceberg",
            schema="gold",
            request_timeout=self._timeout,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql, params or None)
            rows = cur.fetchmany(max_rows)
            cols = [desc[0] for desc in (cur.description or [])]
            return cols, [{col: _serialize_value(val) for col, val in zip(cols, row)} for row in rows]
        finally:
            conn.close()

    async def list_tables(self, topic: str | None = None) -> dict[str, Any]:
        _cols, rows = await asyncio.to_thread(self._query_sync, "SHOW TABLES FROM iceberg.gold", None, 200)
        names = [str(next(iter(r.values()))) for r in rows]
        filt = (topic or "").strip().lower()
        if filt:
            names = [n for n in names if n.startswith(f"{filt}__") or filt in n.lower()]
        grouped: dict[str, list[str]] = {}
        for n in names:
            prefix = n.split("__", 1)[0] if "__" in n else "other"
            grouped.setdefault(prefix, []).append(n)
        return {
            "catalog_schema": "iceberg.gold",
            "topic_filter": topic or None,
            "total_tables": len(names),
            "topics": {
                k: {"description": TOPIC_DESCRIPTIONS.get(k, ""), "tables": v}
                for k, v in sorted(grouped.items())
            },
        }

    async def describe_table(self, table_name: str) -> dict[str, Any]:
        clean = (table_name or "").strip().strip("`").strip('"').lower()
        clean = clean.split(".")[-1]
        if not _IDENT_RE.match(clean):
            return {"error": f"Tên bảng không hợp lệ: '{table_name}'."}
        _cols, rows = await asyncio.to_thread(
            self._query_sync,
            f"DESCRIBE iceberg.gold.{clean}",
            None,
            150,
        )
        return {
            "table": f"iceberg.gold.{clean}",
            "column_count": len(rows),
            "columns": [
                {"name": r.get("Column"), "type": r.get("Type"), "comment": r.get("Comment") or ""}
                for r in rows
            ],
        }

    async def query_readonly(self, sql: str, limit: int = 50) -> dict[str, Any]:
        safe_sql, err = validate_gold_sql(sql)
        if err or not safe_sql:
            return {"error": err or "SQL không hợp lệ."}
        safe_limit = max(1, min(int(limit), 100))
        wrapped = f"SELECT * FROM (\n{safe_sql}\n) AS _bighouse_q LIMIT {safe_limit}"
        cols, rows = await asyncio.to_thread(self._query_sync, wrapped, None, safe_limit)
        return {
            "source": "iceberg.gold",
            "executed_sql": wrapped,
            "columns": cols,
            "row_count": len(rows),
            "limit": safe_limit,
            "rows": rows,
        }

    async def get_recommendations(
        self,
        product_key: str | None = None,
        customer_key: str | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 25))
        if customer_key and customer_key.strip():
            ck = customer_key.strip()
            sql = (
                "SELECT r.customer_key, r.market, r.rank, r.product_key, r.score, r.model_version, "
                "d.title, d.category_l1, d.category_l2, d.price_usd, d.avg_rating, d.n_reviews "
                "FROM iceberg.gold.reco__user_top_n r "
                "LEFT JOIN iceberg.gold.search__product_documents d ON r.product_key = d.product_key "
                "WHERE r.customer_key = ? "
                f"ORDER BY r.rank ASC LIMIT {safe_limit}"
            )
            _cols, rows = await asyncio.to_thread(self._query_sync, sql, [ck], safe_limit)
            return {"type": "user_top_n", "customer_key": ck, "returned": len(rows), "recommendations": rows}
        if product_key and product_key.strip():
            pk = product_key.strip()
            sql = (
                "SELECT r.product_key, r.rank, r.similar_product_key, r.score, r.model_version, "
                "d.title, d.category_l1, d.category_l2, d.price_usd, d.avg_rating, d.n_reviews "
                "FROM iceberg.gold.reco__item_similar r "
                "LEFT JOIN iceberg.gold.search__product_documents d ON r.similar_product_key = d.product_key "
                "WHERE r.product_key = ? "
                f"ORDER BY r.rank ASC LIMIT {safe_limit}"
            )
            _cols, rows = await asyncio.to_thread(self._query_sync, sql, [pk], safe_limit)
            return {"type": "item_similar", "product_key": pk, "returned": len(rows), "recommendations": rows}
        # Fallback: sample top item-similar pairs by score
        sql = (
            "SELECT r.product_key, r.rank, r.similar_product_key, r.score, r.model_version, "
            "d.title, d.category_l1, d.category_l2, d.price_usd "
            "FROM iceberg.gold.reco__item_similar r "
            "LEFT JOIN iceberg.gold.search__product_documents d ON r.similar_product_key = d.product_key "
            "WHERE r.rank = 1 "
            f"ORDER BY r.score DESC LIMIT {safe_limit}"
        )
        _cols, rows = await asyncio.to_thread(self._query_sync, sql, None, safe_limit)
        return {"type": "top_similar_pairs_sample", "returned": len(rows), "recommendations": rows}

    async def search_support_kb(self, query: str, limit: int = 8) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 27))
        q = (query or "").strip().lower()
        sql = (
            "SELECT intent, intent_group, n_examples, question_examples, answer_template "
            "FROM iceberg.gold.search__support_kb ORDER BY intent ASC LIMIT 100"
        )
        _cols, rows = await asyncio.to_thread(self._query_sync, sql, None, 100)
        if q:
            words = [w for w in re.split(r"\s+", q) if len(w) >= 2]
            scored: list[tuple[int, dict[str, Any]]] = []
            for r in rows:
                haystack = " ".join(
                    [
                        str(r.get("intent", "")),
                        str(r.get("intent_group", "")),
                        str(r.get("answer_template", "")),
                        " ".join(str(x) for x in (r.get("question_examples") or [])),
                    ]
                ).lower()
                score = sum(1 for w in words if w in haystack)
                if score > 0:
                    scored.append((score, r))
            scored.sort(key=lambda item: item[0], reverse=True)
            rows = [item[1] for item in scored[:safe_limit]]
        else:
            rows = rows[:safe_limit]
        return {"source": "iceberg.gold.search__support_kb", "query": query, "returned": len(rows), "intents": rows}
