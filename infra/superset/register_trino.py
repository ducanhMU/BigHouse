"""Đăng ký (hoặc cập nhật) kết nối 'Lakehouse (Trino)' — user Trino `superset`, chỉ đọc silver/gold."""
import json
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db
    from superset.models.core import Database

    name = "Lakehouse (Trino)"
    uri = f"trino://superset:{os.environ['TRINO_SUPERSET_PASSWORD']}@trino:8443/iceberg"
    d = db.session.query(Database).filter_by(database_name=name).one_or_none() or Database(database_name=name)
    d.set_sqlalchemy_uri(uri)
    d.extra = json.dumps({"engine_params": {"connect_args": {"http_scheme": "https", "verify": False}},
                          "allows_virtual_table_explore": True})
    d.expose_in_sqllab = True
    d.allow_run_async = False
    db.session.add(d)
    db.session.commit()
    print(f"database '{name}': OK (id={d.id})")
