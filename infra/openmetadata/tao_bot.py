#!/usr/bin/env python3
"""Tạo bot chỉ đọc trên OpenMetadata cho NiFi và serving, ghi token vào .env. Chạy lại không tạo trùng.

Trên server, root, trong /opt/lakehouse:
    python3 infra/openmetadata/tao_bot.py             # tạo nếu chưa có; token trong .env còn dùng được thì giữ
    python3 infra/openmetadata/tao_bot.py --doi-token # cấp token mới (token cũ mất hiệu lực)

Token không in ra màn hình. Sau khi chạy, tạo lại container dùng token: docker compose up -d nifi (và serving).
"""
import os
import sys

from om_api import ROOT, Om, doc_env

BOT = {
    "nifi-bot": ("OPENMETADATA_NIFI_BOT_TOKEN", "NiFi đọc tag Ingest.* và custom property để nạp bảng (QĐ-003)"),
    "serving-catalog-bot": ("OPENMETADATA_SERVING_BOT_TOKEN", "Serving/chatbot tra catalog, mô tả, lineage"),
}


def ghi_env(key, val):
    """Sửa tại chỗ, giữ nguyên chủ sở hữu và quyền của .env."""
    p = os.path.join(ROOT, ".env")
    with open(p, encoding="utf-8") as f:
        lines = f.read().splitlines()
    moi = [ln for ln in lines if not ln.startswith(key + "=")] + [f"{key}={val}"]
    with open(p, "r+", encoding="utf-8") as f:
        f.write("\n".join(moi) + "\n")
        f.truncate()


def con_dung(token, ten):
    try:
        return bool(token) and Om(token).goi("GET", "/users/loggedInUser").get("name") == ten
    except RuntimeError:
        return False


def main():
    doi = "--doi-token" in sys.argv[1:]
    om, env = Om(), doc_env()
    # Vai trò chỉ xem, và cấm hẳn mọi thao tác ghi (vai trò mặc định của tổ chức cho sửa mô tả/tag)
    om.goi("PUT", "/policies", {
        "name": "BotChiDocPolicy", "description": "Bot: chỉ xem metadata", "enabled": True, "rules": [
            {"name": "xem", "resources": ["All"], "effect": "allow", "operations": ["ViewAll"]},
            {"name": "cam-ghi", "resources": ["All"], "effect": "deny", "operations": ["Create", "Delete", "EditAll"]}]})
    role = om.goi("PUT", "/roles", {"name": "BotChiDoc", "displayName": "Bot chỉ đọc",
                                    "description": "Dùng cho nifi-bot, serving-catalog-bot", "policies": ["BotChiDocPolicy"]})
    print("OK   role BotChiDoc")
    for ten, (key, mo_ta) in BOT.items():
        u = om.goi("GET", f"/users/name/{ten}?fields=roles", bo_qua=(404,))
        if not u:
            u = om.goi("PUT", "/users", {
                "name": ten, "email": f"{ten}@open-metadata.org", "displayName": ten, "description": mo_ta,
                "isBot": True, "roles": [role["id"]],
                "authenticationMechanism": {"authType": "JWT", "config": {"JWTTokenExpiry": "Unlimited"}}})
        if not om.goi("GET", f"/bots/name/{ten}", bo_qua=(404,)):
            om.goi("PUT", "/bots", {"name": ten, "displayName": ten, "description": mo_ta, "botUser": ten})
        if not doi and con_dung(env.get(key), ten):
            print(f"OK   {ten}: token trong .env còn dùng được, giữ nguyên")
            continue
        if doi:
            om.goi("PUT", f"/users/generateToken/{u['id']}", {"JWTTokenExpiry": "Unlimited"})
        tok = om.goi("GET", f"/users/token/{u['id']}")["JWTToken"]
        if not con_dung(tok, ten):
            sys.exit(f"LỖI  {ten}: token vừa tạo không dùng được")
        ghi_env(key, tok)
        print(f"OK   {ten}: đã ghi token vào .env ({key})")
    print("Xong. Tiếp theo: docker compose up -d nifi")


if __name__ == "__main__":
    main()
