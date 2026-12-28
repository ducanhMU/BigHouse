#!/usr/bin/env python3
"""Dựng 8 dashboard Superset trên gold theo data_design/05 §11 (chạy lại được: tìm theo tên rồi cập nhật).

Chạy trên server, root, trong /opt/lakehouse:
    make superset-dashboards
(= đẩy file này vào container superset, đăng nhập bằng SUPERSET_ADMIN_* của .env, gọi REST API qua localhost:8088)

Không đụng dashboard/chart có sẵn của người khác: chỉ sửa chart có tên nằm trong SPEC dưới đây.
Mọi truy vấn chạy trên Trino (user superset, chỉ đọc silver/gold); kết quả cache Redis theo superset_config.py.
"""
import json
import os
import sys

import requests

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
DB_NAME = "Lakehouse (Trino)"
SCHEMA = "gold"
CACHE_S = 3600          # gold build hằng giờ: cache 1 giờ cho mỗi chart

S = requests.Session()


def api(method, path, **kw):
    r = S.request(method, URL + "/api/v1/" + path, timeout=120, **kw)
    if r.status_code >= 400:
        sys.exit(f"LỖI {method} {path}: {r.status_code} {r.text[:600]}")
    return r.json() if r.text else {}


def dang_nhap():
    t = api("POST", "security/login", json={"username": os.environ["SUPERSET_ADMIN_USER"],
                                             "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                             "provider": "db", "refresh": True})["access_token"]
    S.headers["Authorization"] = f"Bearer {t}"
    S.headers["X-CSRFToken"] = api("GET", "security/csrf_token/")["result"]
    S.headers["Referer"] = URL


def tim(kind, col, val):
    q = f"(filters:!((col:{col},opr:eq,value:'{val}')),page_size:100)"
    return [r for r in api("GET", f"{kind}/?q={q}")["result"] if r.get(col) == val]


# ---------------------------------------------------------------- metric / chart helpers
def m(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


SUM_USD = m("SUM(order_value_usd)", "Doanh thu (USD)")
N_ORDERS = m("SUM(n_orders)", "Số đơn")
TAT_CA = "No filter"


def big(title, ds, metric, fmt="SMART_NUMBER", sub=""):
    return dict(title=title, ds=ds, viz="big_number_total", w=3, h=40,
                p={"metric": metric, "y_axis_format": fmt, "subheader": sub})


def line(title, ds, x, metrics, groupby=(), grain="P1M", w=6, h=50, fmt="SMART_NUMBER", bar=False, stack=False,
         filters=()):
    return dict(title=title, ds=ds, viz="echarts_timeseries_bar" if bar else "echarts_timeseries_line", w=w, h=h,
                p={"x_axis": x, "time_grain_sqla": grain, "metrics": list(metrics), "groupby": list(groupby),
                   "y_axis_format": fmt, "row_limit": 50000, "x_axis_sort_asc": True, "truncate_metric": True,
                   "show_legend": True, "rich_tooltip": True, "stack": "Stack" if stack else None,
                   "adhoc_filters": list(filters), "markerEnabled": not bar, "markerSize": 4})


def cat_bar(title, ds, x, metrics, groupby=(), limit=15, w=6, h=50, fmt="SMART_NUMBER", horizontal=False,
            stack=False, filters=(), sort_metric=True):
    """Cột theo một chiều phân loại (không phải thời gian)."""
    p = {"x_axis": x, "metrics": list(metrics), "groupby": list(groupby), "y_axis_format": fmt,
         "row_limit": 10000, "show_legend": bool(groupby), "orientation": "horizontal" if horizontal else "vertical",
         "stack": "Stack" if stack else None, "adhoc_filters": list(filters), "truncate_metric": True,
         "x_axis_sort": metrics[0]["label"] if sort_metric else x,
         "x_axis_sort_asc": (horizontal if sort_metric else not horizontal),
         "x_axis_sort_series": "sum", "x_axis_sort_series_ascending": horizontal,
         "show_value": not groupby}
    if limit:
        p["series_limit"] = limit
        p["timeseries_limit_metric"] = metrics[0]
        p["row_limit"] = limit if not groupby else 10000
    return dict(title=title, ds=ds, viz="echarts_timeseries_bar", w=w, h=h, p=p)


def pie(title, ds, groupby, metric, w=4, h=50, donut=True, limit=10):
    return dict(title=title, ds=ds, viz="pie", w=w, h=h,
                p={"groupby": [groupby], "metric": metric, "row_limit": limit, "show_labels": True,
                   "label_type": "key_percent", "donut": donut, "show_legend": w > 4, "sort_by_metric": True,
                   "labels_outside": True, "label_line": True,
                   "number_format": "SMART_NUMBER", "outerRadius": 70, "innerRadius": 35})


def table(title, ds, groupby=(), metrics=(), columns=(), order=None, desc=True, limit=20, w=6, h=50,
          filters=(), fmt=None):
    p = {"row_limit": limit, "adhoc_filters": list(filters), "table_timestamp_format": "%Y-%m-%d",
         "include_search": True, "show_cell_bars": True, "server_pagination": False}
    if columns:
        p.update(query_mode="raw", all_columns=list(columns),
                 order_by_cols=[json.dumps([order, not desc])] if order else [])
    else:
        p.update(query_mode="aggregate", groupby=list(groupby), metrics=list(metrics),
                 timeseries_limit_metric=order or (metrics[0] if metrics else None), order_desc=desc)
    cfg = {}
    for mt in metrics:
        lb = mt["label"]
        if lb.startswith("%") or lb.startswith("Tỷ lệ") or lb in ("Bỏ giỏ", "Độ chính xác"):
            cfg[lb] = {"d3NumberFormat": ".1%"}
        elif "USD" in lb:
            cfg[lb] = {"d3NumberFormat": "$,.0f"}
        elif lb.startswith("Điểm"):
            cfg[lb] = {"d3NumberFormat": ".2f"}
        else:
            cfg[lb] = {"d3NumberFormat": ",d"}
    cfg.update(fmt or {})
    if cfg:
        p["column_config"] = cfg
    return dict(title=title, ds=ds, viz="table", w=w, h=h, p=p)


def funnel(title, ds, w=6, h=50):
    return dict(title=title, ds=ds, viz="funnel", w=w, h=h,
                p={"groupby": ["buoc"], "metric": m("SUM(n)", "Số phiên"), "row_limit": 10,
                   "sort_by_metric": True, "label_type": "key_value_percent", "show_labels": True,
                   "show_legend": False, "number_format": "SMART_NUMBER"})


PCT = ",.1%"
USD = "$,.3s"

# ---------------------------------------------------------------- dataset ảo (SQL)
VIRTUAL = {
    "v_funnel_buoc": """
select f.market, f.session_date, f.traffic_source, f.device_category, b.buoc, b.thu_tu,
       case b.thu_tu when 1 then f.n_sessions when 2 then f.n_view_item when 3 then f.n_add_to_cart
                     when 4 then f.n_checkout when 5 then f.n_payment else f.n_purchase end as n
from gold.funnel__daily f
cross join (values (1, '1. Phiên'), (2, '2. Xem sản phẩm'), (3, '3. Thêm giỏ'), (4, '4. Thanh toán'),
                   (5, '5. Nhập thanh toán'), (6, '6. Mua')) as b(thu_tu, buoc)""",
    "v_review_thang": """
select market, source_system, category_l1, review_month, rating_label,
       coalesce(sentiment_label, 'chưa chấm') as sentiment_label, count(*) as n_reviews,
       avg(rating) as avg_rating, avg(sentiment_score) as avg_sentiment,
       count_if(is_rating_text_mismatch) as n_mismatch
from gold.cx__review_sentiment
where review_month >= date '2015-01-01'
group by 1, 2, 3, 4, 5, 6""",
    "v_ml_model_runs": """
select model_name, version, trained_at, train_rows, is_active, model_uri, params,
       element_at(metrics, 'f1_macro') as f1_macro, element_at(metrics, 'accuracy') as accuracy,
       element_at(metrics, 'n_classes') as n_classes, element_at(metrics, 'auc') as auc,
       element_at(metrics, 'precision_at_10') as precision_at_10,
       element_at(metrics, 'precision_at_10_popular') as precision_at_10_popular
from gold.ml__model_runs""",
    "v_m5_nhom_diem": """
select market, converted, p_purchase,
       format('%.1f–%.1f', floor(p_purchase * 10) / 10, floor(p_purchase * 10) / 10 + 0.1) as nhom_diem
from gold.ml__session_purchase_scores""",
    "v_reco_top_sp": """
select r.market, r.product_key,
       coalesce(p.title, 'Olist ' || coalesce(p.category_l1, '?') || ' #' || substr(r.product_key, 7, 6)) as title,
       count(*) as n_khach
from gold.reco__user_top_n r left join silver.ecom__products p on p.product_key = r.product_key
group by 1, 2, 3""",
    "v_reco_tuong_tu": """
with hot as (select product_key, count(*) as n from gold.reco__interactions group by 1 order by 2 desc limit 30)
select coalesce(p1.title, s.product_key) as san_pham, max(h.n) as n_tuong_tac,
       array_join(array_agg(coalesce(p2.title, s.similar_product_key) || format(' (%.2f)', s.score) order by s.rank),
                  '  |  ') as tuong_tu_top3
from gold.reco__item_similar s join hot h on h.product_key = s.product_key
left join silver.ecom__products p1 on p1.product_key = s.product_key
left join silver.ecom__products p2 on p2.product_key = s.similar_product_key
where s.rank <= 3
group by 1""",
    "v_ml_tap_huan_luyen": """
select 'M1 cảm xúc review' as bai_toan, label as nhan, split, count(*) as n from gold.ml__review_training group by 2, 3
union all
select 'M2 intent ticket', intent_group, split, count(*) from gold.ml__ticket_training group by 2, 3
union all
select 'M3 danh mục sản phẩm', category_l1, split, count(*) from gold.ml__category_training group by 2, 3""",
    "v_dq_kich_ban_moi_nhat": """
select d.* from gold.dq__injected_vs_detected d
where d.run_id = (select max_by(run_id, run_date) from gold.dq__injected_vs_detected)""",
}

# ---------------------------------------------------------------- 8 dashboard
NO_EXT = [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "market <> 'EXT'"}]

SPEC = [
    ("tong-quan", "1. Tổng quan tập đoàn (USD, 4 thị trường)", [
        [big("Doanh thu (USD)", "sales__daily", SUM_USD, USD),
         big("Số đơn hợp lệ", "sales__daily", N_ORDERS),
         big("Giá trị đơn TB (USD)", "sales__daily", m("SUM(order_value_usd)/NULLIF(SUM(n_orders),0)", "AOV"), "$,.2f"),
         big("Tỷ lệ giao trễ (đơn đã giao)", "ops__delivery_sla",
             m("SUM(n_late)*1.0/NULLIF(SUM(n_delivered),0)", "% trễ"), PCT)],
        [line("Doanh thu USD theo tháng và thị trường", "sales__daily", "sale_date", [SUM_USD], ["market"], w=8,
              fmt=USD),
         pie("Tỷ trọng doanh thu theo thị trường", "sales__daily", "market", SUM_USD)],
        [cat_bar("Top danh mục theo doanh thu (USD)", "sales__category_monthly", "category_l1",
                 [m("SUM(items_value_usd)", "Doanh thu hàng (USD)")], limit=15, fmt=USD,
                 horizontal=True, w=7, h=60),
         table("Tóm tắt theo thị trường", "sales__daily", ["market", "currency"],
               [N_ORDERS, SUM_USD, m("SUM(order_value_local)", "Doanh thu nội tệ"),
                m("SUM(order_value_usd)/NULLIF(SUM(n_orders),0)", "AOV (USD)"),
                m("SUM(n_new_customers)", "Khách mới")], w=5, h=60)],
    ]),
    ("ban-hang-thi-truong", "2. Bán hàng theo thị trường", [
        [line("Số đơn theo tuần", "sales__daily", "sale_date", [N_ORDERS], ["market"], grain="P1W", w=6),
         line("Khách mới theo tháng", "sales__daily", "sale_date",
              [m("SUM(n_new_customers)", "Khách mới")], ["market"], w=6, bar=True, stack=True)],
        [table("Top 20 sản phẩm (USD)", "sales__product_monthly", ["market", "title", "category_l1"],
               [m("SUM(n_units)", "SL bán"), m("SUM(items_value_usd)", "Doanh thu (USD)"),
                m("AVG(return_rate)", "Tỷ lệ trả")], w=7, h=60),
         cat_bar("Top 15 người bán (USD)", "ops__seller_scorecard", "seller_key",
                 [m("SUM(items_value_usd)", "Doanh thu hàng (USD)")], limit=15, horizontal=True, fmt=USD, w=5, h=60)],
        [line("Tỷ lệ giao trễ theo tháng", "ops__delivery_sla", "order_month",
              [m("SUM(n_late)*1.0/NULLIF(SUM(n_delivered),0)", "% giao trễ")], ["market"], fmt=PCT, w=6,
              filters=[{"expressionType": "SQL", "clause": "HAVING", "sqlExpression": "SUM(n_delivered) >= 50"}]),
         cat_bar("Đơn theo vùng khách (top 15)", "sales__orders_wide", "customer_region",
                 [m("COUNT(*)", "Số đơn")], limit=15, w=6, filters=[
                     {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "is_valid_sale"}])],
    ]),
    ("pheu-tim-kiem", "3. Phễu và tìm kiếm", [
        [big("Phiên", "funnel__daily", m("SUM(n_sessions)", "Phiên")),
         big("Tỷ lệ chuyển đổi", "funnel__daily", m("SUM(n_purchase)*1.0/NULLIF(SUM(n_sessions),0)", "CR"), PCT),
         big("Giá trị mua (USD)", "funnel__daily", m("SUM(purchase_value_usd)", "USD"), USD),
         big("Thời lượng phiên TB (giây)", "funnel__daily",
             m("SUM(avg_duration_s*n_sessions)/NULLIF(SUM(n_sessions),0)", "giây"), ",.0f")],
        [funnel("Phễu mua hàng", "v_funnel_buoc", w=5),
         cat_bar("Tỷ lệ chuyển đổi theo thị trường và thiết bị", "funnel__daily", "market",
                 [m("SUM(n_purchase)*1.0/NULLIF(SUM(n_sessions),0)", "Tỷ lệ chuyển đổi")], ["device_category"],
                 limit=0, fmt=PCT, w=7, sort_metric=False)],
        [cat_bar("Phiên theo nguồn truy cập", "funnel__daily", "traffic_source",
                 [m("SUM(n_sessions)", "Phiên")], ["market"], limit=10, stack=True, w=6),
         pie("Thiết bị", "funnel__daily", "device_category", m("SUM(n_sessions)", "Phiên"), w=3),
         pie("Kênh (medium)", "funnel__daily", "traffic_medium", m("SUM(n_sessions)", "Phiên"), w=3)],
        [table("Từ khoá tìm nhiều nhất", "funnel__search_terms", ["market", "search_term_norm"],
               [m("SUM(n_searches)", "Lượt tìm"), m("AVG(pct_zero_results)", "% không kết quả"),
                m("AVG(pct_sessions_converted)", "% phiên mua")], limit=25, w=6, h=60),
         table("Từ khoá không ra kết quả (cơ hội bổ sung hàng)", "funnel__search_terms",
               ["market", "search_term_norm"],
               [m("SUM(n_searches*pct_zero_results)", "Lượt không kết quả"), m("SUM(n_searches)", "Lượt tìm")],
               limit=25, w=6, h=60, filters=[{"expressionType": "SQL", "clause": "WHERE",
                                              "sqlExpression": "pct_zero_results > 0"}])],
        [table("Sản phẩm xem nhiều mua ít", "funnel__product",
               ["market", {"expressionType": "SQL", "sqlExpression": "COALESCE(title, product_key)",
                           "label": "Sản phẩm"}, "category_l1"],
               [m("SUM(n_views)", "Lượt xem"), m("SUM(n_purchase_sessions)", "Phiên mua"),
                m("SUM(n_purchase_sessions)*1.0/NULLIF(SUM(n_view_sessions),0)", "Tỷ lệ xem→mua"),
                m("AVG(cart_abandon_rate)", "Bỏ giỏ")], limit=25, w=12,
               filters=[{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "is_high_view_low_buy"}])],
    ]),
    ("hanh-trinh-khach", "4. Hành trình và phân khúc khách", [
        [big("Khách có đơn", "journey__customer_360", m("COUNT_IF(n_orders > 0)", "Khách")),
         big("Chi tiêu TB/khách (USD)", "journey__customer_360",
             m("AVG(total_spend_usd) FILTER (WHERE n_orders > 0)", "USD"), "$,.2f"),
         big("Khách mua lại", "journey__customer_360",
             m("COUNT_IF(n_orders > 1)*1.0/NULLIF(COUNT_IF(n_orders > 0),0)", "%"), PCT),
         big("Khách có khiếu nại", "journey__customer_360", m("COUNT_IF(n_tickets > 0)", "Khách"))],
        [pie("Phân khúc RFM (số khách)", "journey__customer_360", "rfm_segment", m("COUNT(*)", "Khách"), w=5, limit=12),
         cat_bar("Doanh thu theo phân khúc RFM (USD)", "journey__customer_360", "rfm_segment",
                 [m("SUM(total_spend_usd)", "Chi tiêu (USD)")], ["market"], limit=12, stack=True, fmt=USD, w=7)],
        [cat_bar("Nguồn chạm đầu tiên của đơn", "journey__path_to_purchase", "first_touch_source",
                 [m("COUNT(*)", "Số đơn")], ["market"], limit=10, stack=True, w=6,
                 filters=[{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "first_touch_source IS NOT NULL"}]),
         cat_bar("Số ngày từ phiên đầu đến khi mua (TB)", "journey__path_to_purchase", "market",
                 [m("AVG(days_first_session_to_purchase)", "Ngày"), m("AVG(n_sessions)", "Số phiên")],
                 limit=0, w=6, sort_metric=False)],
        [table("Top 25 khách theo chi tiêu", "journey__customer_360",
               columns=["customer_key", "market", "city", "n_orders", "total_spend_usd", "rfm_segment",
                        "recency_days", "n_tickets", "avg_review_rating"], order="total_spend_usd", limit=25, w=12)],
    ]),
    ("tieng-noi-khach-hang", "5. Tiếng nói khách hàng", [
        [big("Số review", "v_review_thang", m("SUM(n_reviews)", "Review")),
         big("Điểm TB", "v_review_thang", m("SUM(avg_rating*n_reviews)/NULLIF(SUM(n_reviews),0)", "Sao"), ",.2f"),
         big("% review tiêu cực", "v_review_thang",
             m("SUM(n_reviews) FILTER (WHERE rating_label='negative')*1.0/NULLIF(SUM(n_reviews),0)", "%"), PCT),
         big("Ticket CSKH", "cx__tickets_daily", m("SUM(n_tickets)", "Ticket"))],
        [line("Review theo tháng và cảm xúc (từ sao)", "v_review_thang", "review_month",
              [m("SUM(n_reviews)", "Review")], ["rating_label"], bar=True, stack=True, w=7),
         pie("Review theo nguồn", "v_review_thang", "source_system", m("SUM(n_reviews)", "Review"), w=5)],
        [table("Danh mục bị chê nhiều", "v_review_thang", ["category_l1"],
               [m("SUM(n_reviews)", "Review"),
                m("SUM(avg_rating*n_reviews)/NULLIF(SUM(n_reviews),0)", "Điểm TB"),
                m("SUM(n_reviews) FILTER (WHERE rating_label='negative')*1.0/NULLIF(SUM(n_reviews),0)",
                  "% tiêu cực")],
               order=m("SUM(n_reviews) FILTER (WHERE rating_label='negative')*1.0/NULLIF(SUM(n_reviews),0)",
                       "% tiêu cực"), limit=20, w=6, h=60),
         table("Giao trễ ảnh hưởng đánh giá", "cx__late_delivery_impact", ["market", "delay_bucket"],
               [m("SUM(n_orders)", "Đơn"), m("SUM(avg_review_rating*n_orders)/NULLIF(SUM(n_orders),0)", "Điểm TB"),
                m("SUM(pct_negative_review*n_orders)/NULLIF(SUM(n_orders),0)", "% review tiêu cực"),
                m("SUM(pct_with_ticket*n_orders)/NULLIF(SUM(n_orders),0)", "% có ticket"),
                m("SUM(repurchase_rate*n_orders)/NULLIF(SUM(n_orders),0)", "Tỷ lệ mua lại")],
               order=m("SUM(n_orders)", "Đơn"), w=6, h=60)],
        [cat_bar("Cảm xúc theo mô hình (M1 / lexicon-pt) và nguồn", "v_review_thang", "source_system",
                 [m("SUM(n_reviews)", "Review")], ["sentiment_label"], limit=0, stack=True, w=6, h=50,
                 sort_metric=False),
         big("Review lệch sao ↔ nội dung", "v_review_thang",
             m("SUM(n_mismatch)*1.0/NULLIF(SUM(n_reviews) FILTER (WHERE sentiment_label <> 'chưa chấm'),0)", "%"),
             PCT, sub="sao cao mà chê, hoặc sao thấp mà khen"),
         big("Điểm cảm xúc TB (−1…1)", "v_review_thang",
             m("SUM(avg_sentiment*n_reviews)/NULLIF(SUM(n_reviews) FILTER (WHERE avg_sentiment IS NOT NULL),0)",
               "điểm"), ",.2f")],
        [table("Chủ đề phàn nàn theo danh mục (M4, LDA trên review 1–2 sao)", "cx__complaint_topics",
               columns=["category_l1", "topic_id", "top_terms", "n_reviews", "avg_rating", "example_review"],
               order="n_reviews", limit=60, w=12, h=70,
               fmt={"avg_rating": {"d3NumberFormat": ".2f"}, "n_reviews": {"d3NumberFormat": ",d"}})],
        [cat_bar("Ticket theo intent", "cx__tickets_daily", "intent", [m("SUM(n_tickets)", "Ticket")],
                 limit=15, horizontal=True, w=7, h=60),
         cat_bar("Mức khẩn cấp ticket", "cx__tickets_daily", "market",
                 [m("SUM(n_high_urgency)", "Cao"), m("SUM(n_medium_urgency)", "Vừa"), m("SUM(n_low_urgency)", "Thấp")],
                 limit=0, stack=True, w=5, h=60, sort_metric=False)],
    ]),
    ("giao-hang-tra-hang", "6. Giao hàng và trả hàng", [
        [big("Đơn đã giao", "ops__delivery_sla", m("SUM(n_delivered)", "Đơn")),
         big("Số ngày giao TB", "ops__delivery_sla",
             m("SUM(avg_delivery_days*n_delivered)/NULLIF(SUM(n_delivered),0)", "Ngày"), ",.1f"),
         big("% giao trễ", "ops__delivery_sla", m("SUM(n_late)*1.0/NULLIF(SUM(n_delivered),0)", "%"), PCT),
         big("Giá trị trả hàng (USD)", "ops__returns", m("SUM(return_value_usd)", "USD"), USD)],
        [line("Số ngày giao TB và P90 theo tháng", "ops__delivery_sla", "order_month",
              [m("SUM(avg_delivery_days*n_delivered)/NULLIF(SUM(n_delivered),0)", "TB"),
               m("MAX(p90_delivery_days)", "P90 (max vùng)")], w=6),
         cat_bar("% giao trễ theo vùng (top 15)", "ops__delivery_sla", "region",
                 [m("SUM(n_late)*1.0/NULLIF(SUM(n_delivered),0)", "% giao trễ")], limit=15, fmt=PCT, w=6,
                 filters=[{"expressionType": "SQL", "clause": "HAVING", "sqlExpression": "SUM(n_delivered) >= 100"}])],
        [cat_bar("Trả hàng theo danh mục (USD)", "ops__returns", "category_l1",
                 [m("SUM(return_value_usd)", "Giá trị trả (USD)")], limit=12,
                 horizontal=True, fmt=USD, w=6, h=60),
         table("Lý do trả hàng hàng đầu", "ops__returns", ["market", "top_reason"],
               [m("SUM(n_return_lines)", "Dòng trả"), m("SUM(n_units_returned)", "SL trả")], w=6, h=60)],
        [pie("Trạng thái đơn hiện tại", "ops__order_lifecycle", "order_status", m("COUNT(*)", "Đơn"), w=4),
         cat_bar("Thời gian xử lý đơn (giờ, TB)", "ops__order_lifecycle", "market",
                 [m("AVG(hours_placed)", "Chờ thanh toán"), m("AVG(hours_paid)", "Chờ giao vận"),
                  m("AVG(hours_shipped)", "Đang giao")], limit=0, stack=True, w=4, sort_metric=False),
         big("Đơn đổi trạng thái lùi", "ops__order_lifecycle", m("COUNT_IF(has_backward_change)", "Đơn"))],
    ]),
    ("chat-luong-du-lieu", "7. Chất lượng dữ liệu và độ tươi", [
        [big("Bảng đúng hạn", "dq__freshness", m("COUNT_IF(is_fresh)*1.0/NULLIF(COUNT(*),0)", "%"), PCT),
         big("Đối soát đạt", "dq__reconciliation", m("COUNT_IF(passed)*1.0/NULLIF(COUNT(*),0)", "%"), PCT),
         big("Dòng bị luật DQ chạm", "dq__daily", m("SUM(n_rows_hit)", "Dòng")),
         big("Kịch bản lỗi bắt được", "v_dq_kich_ban_moi_nhat", m("COUNT_IF(passed)", "Kịch bản"),
             sub="lần chạy generator mới nhất")],
        [table("Độ tươi các bảng silver", "dq__freshness",
               columns=["table_name", "minutes_since_silver", "target_minutes", "is_fresh", "n_rows",
                        "last_silver_ts"], order="minutes_since_silver", limit=50, w=6, h=60),
         table("Lỗi chèn và phát hiện (generator, lần mới nhất)", "v_dq_kich_ban_moi_nhat",
               columns=["scenario", "n_injected", "n_found", "n_detected", "detection_rate_arrived", "passed"],
               order="scenario", desc=False, limit=30, w=6, h=60)],
        [cat_bar("Dòng bị chạm theo luật DQ (top 20)", "dq__daily", "rule", [m("SUM(n_rows_hit)", "Dòng")],
                 limit=20, horizontal=True, w=6, h=60),
         table("Đối soát chưa đạt", "dq__reconciliation",
               columns=["check_date", "market", "check_name", "expected", "actual", "diff", "note"],
               order="check_date", limit=50, w=6, h=60,
               filters=[{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "NOT passed"}])],
    ]),
    ("mo-hinh-ml", "8. Mô hình ML", [
        [cat_bar("Tập huấn luyện theo bài toán và split", "v_ml_tap_huan_luyen", "bai_toan",
                 [m("SUM(n)", "Mẫu")], ["split"], limit=0, stack=True, w=6, sort_metric=False),
         cat_bar("M1: phân bố nhãn cảm xúc", "v_ml_tap_huan_luyen", "nhan", [m("SUM(n)", "Mẫu")], limit=5, w=6,
                 filters=[{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "bai_toan = 'M1 cảm xúc review'"}])],
        [cat_bar("M2: nhóm intent (Bitext)", "v_ml_tap_huan_luyen", "nhan", [m("SUM(n)", "Mẫu")], limit=15,
                 horizontal=True, w=6, filters=[{"expressionType": "SQL", "clause": "WHERE",
                                                 "sqlExpression": "bai_toan = 'M2 intent ticket'"}]),
         cat_bar("M3: danh mục sản phẩm", "v_ml_tap_huan_luyen", "nhan", [m("SUM(n)", "Mẫu")], limit=20,
                 horizontal=True, w=6, filters=[{"expressionType": "SQL", "clause": "WHERE",
                                                 "sqlExpression": "bai_toan = 'M3 danh mục sản phẩm'"}])],
        [cat_bar("Đặc trưng phiên: tỷ lệ phiên có mua theo thiết bị", "ml__session_features", "device_category",
                 [m("AVG(CASE WHEN label THEN 1e0 ELSE 0e0 END)", "Tỷ lệ mua")], ["market"], limit=0, fmt=PCT, w=6),
         line("Tỷ lệ phiên có mua theo giờ trong ngày", "ml__session_features", "start_hour_local",
              [m("AVG(CASE WHEN label THEN 1e0 ELSE 0e0 END)", "Tỷ lệ mua")], ["market"], grain=None, fmt=PCT, w=6)],
        [table("Độ chính xác M2 trên ticket thật", "ml__ticket_intent_eval", ["market", "intent_model"],
               [m("SUM(n_tickets)", "Ticket"), m("SUM(n_predicted)", "Đã dự đoán"),
                m("SUM(n_correct)*1.0/NULLIF(SUM(n_predicted),0)", "Độ chính xác")], w=5, h=40),
         table("Các lần huấn luyện (gold.ml__model_runs)", "v_ml_model_runs",
               columns=["model_name", "version", "is_active", "train_rows", "f1_macro", "accuracy", "auc",
                        "precision_at_10", "precision_at_10_popular", "trained_at"],
               order="trained_at", limit=40, w=7, h=40,
               fmt={c: {"d3NumberFormat": ".3f"} for c in ("f1_macro", "accuracy", "auc", "precision_at_10",
                                                            "precision_at_10_popular")}
               | {"train_rows": {"d3NumberFormat": ",d"}})],
        [cat_bar("M5: đặc trưng quan trọng (GBT, phiên có mua)", "ml__m5_feature_importance", "feature",
                 [m("SUM(importance)", "Độ quan trọng")], limit=12, horizontal=True, w=6, fmt=".1%"),
         cat_bar("M5: tỷ lệ mua thật theo nhóm điểm (phiên 3 ngày gần nhất)", "v_m5_nhom_diem", "nhom_diem",
                 [m("AVG(CASE WHEN converted THEN 1e0 ELSE 0e0 END)", "Tỷ lệ mua thật")], limit=0, fmt=PCT, w=6,
                 sort_metric=False)],
        [cat_bar("M6: sản phẩm được gợi ý cho nhiều khách nhất", "v_reco_top_sp", "title",
                 [m("SUM(n_khach)", "Số khách")], limit=15, horizontal=True, w=6),
         table("M6: sản phẩm tương tự (ALS, 30 sản phẩm nhiều tương tác nhất)", "v_reco_tuong_tu",
               columns=["san_pham", "n_tuong_tac", "tuong_tu_top3"], order="n_tuong_tac", limit=30, w=6, h=50,
               fmt={"n_tuong_tac": {"d3NumberFormat": ",d"}})],
    ]),
]


# ---------------------------------------------------------------- dựng
def database_id():
    r = tim("database", "database_name", DB_NAME)
    if not r:
        sys.exit(f"Không thấy kết nối '{DB_NAME}' (register_trino.py chưa chạy?)")
    return r[0]["id"]


def dataset(db, name, cache={}):
    if name in cache:
        return cache[name]
    sql = VIRTUAL.get(name)
    have = [d for d in tim("dataset", "table_name", name) if d.get("schema") == SCHEMA]
    if have:
        i = have[0]["id"]
        if sql:
            api("PUT", f"dataset/{i}", json={"sql": sql.strip()})
    else:
        body = {"database": db, "schema": SCHEMA, "table_name": name}
        if sql:
            body["sql"] = sql.strip()
        i = api("POST", "dataset/", json=body)["id"]
    # cột ngày/giờ đánh dấu là thời gian để trục x, bộ lọc thời gian dùng được
    cols = api("GET", f"dataset/{i}")["result"]["columns"]
    if sql:  # dataset ảo: làm mới cột theo SQL
        api("PUT", f"dataset/{i}/refresh")
        cols = api("GET", f"dataset/{i}")["result"]["columns"]
    upd = [{"id": c["id"], "column_name": c["column_name"],
            "is_dttm": c["is_dttm"] or (c.get("type") or "").upper().startswith(("DATE", "TIMESTAMP"))}
           for c in cols]
    api("PUT", f"dataset/{i}", json={"columns": upd, "cache_timeout": CACHE_S})
    cache[name] = i
    return i


def query_context(ds, viz, p):
    """query_context lưu kèm chart: API /chart/{id}/data (chatbot, kiểm tự động) cần nó; giao diện thì tự dựng lại."""
    where = " AND ".join(f"({f['sqlExpression']})" for f in p.get("adhoc_filters", []) if f["clause"] == "WHERE")
    having = " AND ".join(f"({f['sqlExpression']})" for f in p.get("adhoc_filters", []) if f["clause"] == "HAVING")
    q = {"filters": [], "extras": {"where": where, "having": having}, "row_limit": p.get("row_limit", 10000),
         "time_range": TAT_CA, "orderby": [], "columns": [], "metrics": []}
    if viz in ("big_number_total", "pie", "funnel"):
        q["metrics"] = [p["metric"]]
        q["columns"] = list(p.get("groupby", []))
        if viz != "big_number_total":
            q["orderby"] = [[p["metric"], False]]
    elif viz.startswith("echarts_timeseries"):
        axis = {"columnType": "BASE_AXIS", "sqlExpression": p["x_axis"], "label": p["x_axis"], "expressionType": "SQL"}
        if p.get("time_grain_sqla"):
            axis["timeGrain"] = p["time_grain_sqla"]
        q["columns"] = [axis] + list(p.get("groupby", []))
        q["metrics"] = p["metrics"]
        q["orderby"] = [[p["metrics"][0], False]] if p.get("timeseries_limit_metric") else []
    elif p.get("query_mode") == "raw":
        q["columns"] = p["all_columns"]
        q["orderby"] = [json.loads(o) for o in p.get("order_by_cols", [])]
    else:
        q["columns"] = p["groupby"]
        q["metrics"] = p["metrics"]
        if p.get("timeseries_limit_metric"):
            q["orderby"] = [[p["timeseries_limit_metric"], not p.get("order_desc", True)]]
    return {"datasource": {"id": ds, "type": "table"}, "force": False, "queries": [q], "form_data": p,
            "result_format": "json", "result_type": "full"}


def chart(db, spec, dash_id):
    ds = dataset(db, spec["ds"])
    params = {"viz_type": spec["viz"], "datasource": f"{ds}__table", "time_range": TAT_CA,
              "adhoc_filters": [], **{k: v for k, v in spec["p"].items() if v is not None}}
    body = {"slice_name": spec["title"], "viz_type": spec["viz"], "datasource_id": ds, "datasource_type": "table",
            "params": json.dumps(params, ensure_ascii=False), "cache_timeout": CACHE_S, "dashboards": [dash_id],
            "query_context": json.dumps(query_context(ds, spec["viz"], params), ensure_ascii=False)}
    have = [c for c in tim("chart", "slice_name", spec["title"])
            if dash_id in [d["id"] for d in api("GET", f"chart/{c['id']}")["result"].get("dashboards", [])]
            or not api("GET", f"chart/{c['id']}")["result"].get("dashboards")]
    if have:
        api("PUT", f"chart/{have[0]['id']}", json=body)
        return have[0]["id"]
    return api("POST", "chart/", json=body)["id"]


def layout(title, rows):
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for r, row in enumerate(rows):
        rid = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for cid, w, h in row:
            k = f"CHART-{cid}"
            pos[rid]["children"].append(k)
            pos[k] = {"type": "CHART", "id": k, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                      "meta": {"chartId": cid, "width": w, "height": h}}
    return pos


def bo_loc(ds_market, ds_time, time_col):
    """Bộ lọc gốc: thị trường + khoảng thời gian (áp cho mọi chart có cột cùng tên)."""
    f = [{"id": "NATIVE_FILTER-thi-truong", "name": "Thị trường", "filterType": "filter_select",
          "type": "NATIVE_FILTER", "targets": [{"datasetId": ds_market, "column": {"name": "market"}}],
          "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "searchAllOptions": False},
          "defaultDataMask": {"filterState": {}, "extraFormData": {}}, "cascadeParentIds": [],
          "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "description": ""}]
    if ds_time:
        f.append({"id": "NATIVE_FILTER-thoi-gian", "name": "Thời gian", "filterType": "filter_time",
                  "type": "NATIVE_FILTER", "targets": [{}], "controlValues": {},
                  "defaultDataMask": {"filterState": {}, "extraFormData": {}}, "cascadeParentIds": [],
                  "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "description": ""})
    return f


def main():
    dang_nhap()
    db = database_id()
    for slug, title, rows in SPEC:
        have = tim("dashboard", "slug", slug)
        dash = have[0]["id"] if have else api("POST", "dashboard/", json={"dashboard_title": title, "slug": slug,
                                                                           "published": True})["id"]
        placed = [[(chart(db, c, dash), c["w"], c["h"]) for c in row] for row in rows]
        first_market = next(c["ds"] for row in rows for c in row
                            if c["ds"] not in ("v_ml_tap_huan_luyen", "v_dq_kich_ban_moi_nhat", "dq__freshness"))
        meta = {"native_filter_configuration": bo_loc(dataset(db, first_market), True, None),
                "color_scheme": "supersetColors", "refresh_frequency": 0, "cross_filters_enabled": True,
                "label_colors": {"BR": "#1f77b4", "UK": "#d62728", "VN": "#2ca02c", "US": "#ff7f0e",
                                 "EXT": "#7f7f7f"}}
        api("PUT", f"dashboard/{dash}", json={"dashboard_title": title, "slug": slug, "published": True,
                                              "position_json": json.dumps(layout(title, placed), ensure_ascii=False),
                                              "json_metadata": json.dumps(meta, ensure_ascii=False)})
        # chart cũ (đã đổi tên/bỏ khỏi SPEC) chỉ gắn với dashboard này thì xoá
        giu = {cid for row in placed for cid, _, _ in row}
        for c in api("GET", f"dashboard/{dash}/charts")["result"]:
            if c["id"] not in giu and len(api("GET", f"chart/{c['id']}")["result"].get("dashboards", [])) <= 1:
                api("DELETE", f"chart/{c['id']}")
                print(f"    xoá chart cũ: {c['slice_name']}")
        print(f"OK  {title:<45} /superset/dashboard/{slug}/  ({sum(len(r) for r in placed)} chart)")


if __name__ == "__main__":
    main()
