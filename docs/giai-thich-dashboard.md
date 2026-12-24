# Giải thích 8 dashboard Superset

> Đọc dashboard thế nào: mỗi chart lấy từ bảng nào, tính ra sao, nhìn vào đâu, và **đang thấy gì** (số liệu ngày 24/12/2026).
> Dashboard dựng bằng script [infra/superset/dashboards/tao_dashboard.py](../infra/superset/dashboards/tao_dashboard.py); sửa chart là sửa script rồi chạy `make superset-dashboards`, không sửa tay trên giao diện (lần dựng sau sẽ ghi đè).
> Bảng nguồn: [thiet-ke-csdl.md §6](thiet-ke-csdl.md#6-gold).

## 0. Trước khi đọc

**Mở:** Superset `http://localhost:8088` qua ssh tunnel ([huong-dan/truy-cap-giao-dien.md](huong-dan/truy-cap-giao-dien.md)) → Dashboards.

**Bộ lọc gốc** (cột trái mỗi dashboard):
- **Thị trường** (BR, UK, VN, US): áp lên mọi chart có cột `market`.
- **Thời gian**: áp lên chart có cột thời gian chính của dashboard.
- Bấm *Apply filters* sau khi chọn.

**Ba điều cần nhớ khi đọc số:**

| Điều | Hệ quả |
|---|---|
| Mỗi thị trường một khoảng thời gian: UK 12/2009–12/2011, BR 09/2016–09/2018, VN/US từ 23/12/2026 | Biểu đồ theo thời gian có 3 cụm rời nhau. So thị trường bằng tỷ lệ (%, AOV), hoặc lọc một thị trường |
| Tiền tổng hợp là **USD** quy đổi theo tỷ giá ngày giao dịch | Doanh thu UK (GBP) và BR (BRL) bị ảnh hưởng tỷ giá thời đó |
| VN/US là dữ liệu sinh, mới chạy khoảng 1–2 ngày | Số VN/US còn nhỏ; tỷ lệ giao trễ, trả hàng chưa có ý nghĩa thống kê |

**Cache:** kết quả chart được giữ 1 giờ. Muốn số mới ngay: menu ⋯ của chart → *Force refresh*.

**Ký hiệu số:** `k` nghìn, `M` triệu, `$` USD. "TB" = trung bình. AOV = giá trị đơn trung bình.

---

## 1. Tổng quan tập đoàn

**Dành cho:** lãnh đạo. **Trả lời:** cả tập đoàn bán được bao nhiêu, ở đâu, nhóm hàng nào.

| Chart | Nguồn | Cách tính | Đọc thế nào |
|---|---|---|---|
| Doanh thu (USD) | `sales__daily` | `SUM(order_value_usd)` các đơn hợp lệ | Tổng doanh thu mọi thị trường trong khoảng lọc |
| Số đơn hợp lệ | `sales__daily` | `SUM(n_orders)`; hợp lệ = không huỷ, không bị chặn (`is_valid_sale`) | |
| Giá trị đơn TB (USD) | `sales__daily` | doanh thu ÷ số đơn | So mức chi mỗi đơn giữa thị trường |
| Tỷ lệ giao trễ | `ops__delivery_sla` | đơn giao sau ngày hẹn ÷ đơn đã giao | Chỉ có BR và shop (UCI không có dữ liệu giao hàng) |
| Doanh thu USD theo tháng và thị trường | `sales__daily` | cộng theo tháng, mỗi thị trường một đường | Xem mùa vụ: UK đỉnh tháng 11 (quà Giáng sinh), BR đỉnh 11/2017 (Black Friday) |
| Tỷ trọng doanh thu theo thị trường | `sales__daily` | bánh tròn | |
| Top danh mục theo doanh thu | `sales__category_monthly` | `SUM(items_value_usd)` theo danh mục chung | `unknown` = sản phẩm UCI chưa gán được danh mục |
| Tóm tắt theo thị trường | `sales__daily` | đơn, USD, doanh thu nội tệ, AOV, khách mới | Bảng đối chiếu nhanh nội tệ ↔ USD |

**Đang thấy:**

| Thị trường | Đơn | Doanh thu USD | AOV |
|---|---:|---:|---:|
| UK | 41.093 | 31,0 tr | 754,6 |
| BR | 98.207 | 4,69 tr | 47,7 |
| VN | 6.229 | 417 k | 66,9 |
| US | 1.554 | 113 k | 72,7 |

UK có AOV cao gấp 15 lần BR vì UCI là **cửa hàng bán sỉ** quà tặng: nhiều khách là cửa hàng mua hàng trăm món một hoá đơn. Không phải lỗi quy đổi. Top danh mục: home_furniture 10,8 tr, home_kitchen 8,6 tr, gifts_party_art 4,0 tr, fashion 3,6 tr; `unknown` còn 2,2 tr.

## 2. Bán hàng theo thị trường

**Dành cho:** quản lý từng thị trường. **Trả lời:** bán thế nào theo thời gian, ai và cái gì bán chạy.

| Chart | Nguồn | Cách tính / Ghi chú |
|---|---|---|
| Số đơn theo tuần | `sales__daily` | đơn hợp lệ gộp theo tuần, mỗi thị trường một đường |
| Khách mới theo tháng | `sales__daily` | khách có đơn đầu tiên trong tháng, cột chồng theo thị trường |
| Top 20 sản phẩm (USD) | `sales__product_monthly` | số lượng bán, doanh thu, tỷ lệ trả TB. Sản phẩm Olist không có tên (nguồn chỉ có mã) |
| Top 15 người bán (USD) | `ops__seller_scorecard` | chỉ BR và shop có người bán |
| Tỷ lệ giao trễ theo tháng | `ops__delivery_sla` | chỉ hiện tháng có ≥ 50 đơn đã giao (bỏ nhiễu tháng ít đơn) |
| Đơn theo vùng khách (top 15) | `sales__orders_wide` | vùng = bang (BR), tỉnh/thành (VN), bang (US); UK không có vùng (UCI chỉ có quốc gia) |

**Nhìn vào đâu:** đường số đơn tuần gãy đột ngột thường là dữ liệu (nguồn ngừng nạp) chứ không phải kinh doanh: đối chiếu dashboard 7.

## 3. Phễu và tìm kiếm

**Dành cho:** marketing, sản phẩm. **Trả lời:** khách rơi ở bước nào, kênh/thiết bị nào chuyển đổi tốt, khách tìm gì mà không thấy.

Dữ liệu từ clickstream GA4 (sinh cho cả 4 thị trường), đã ghép phiên (nghỉ 30 phút là phiên mới) và **bỏ phiên bot**.

| Chart | Nguồn | Cách tính / Đọc thế nào |
|---|---|---|
| Phiên, Tỷ lệ chuyển đổi, Giá trị mua, Thời lượng TB | `funnel__daily` | CR = phiên có mua ÷ tổng phiên |
| Phễu mua hàng | dataset ảo `v_funnel_buoc` | 6 bước: phiên → xem sản phẩm → thêm giỏ → bắt đầu thanh toán → nhập thanh toán → mua. Bước nào hẹp nhất là chỗ mất khách nhiều nhất |
| Tỷ lệ chuyển đổi theo thị trường và thiết bị | `funnel__daily` | cột nhóm: desktop / mobile / tablet trong từng thị trường |
| Phiên theo nguồn truy cập | `funnel__daily` | google, direct, facebook… chồng theo thị trường |
| Thiết bị, Kênh (medium) | `funnel__daily` | bánh tròn tỷ trọng phiên |
| Từ khoá tìm nhiều nhất | `funnel__search_terms` | từ khoá đã chuẩn hoá (thường hoá, bỏ dấu câu); % không kết quả; % phiên tìm rồi mua |
| Từ khoá không ra kết quả | `funnel__search_terms` | lượt tìm × % không kết quả: **cơ hội bổ sung hàng** hoặc sửa từ đồng nghĩa |
| Sản phẩm xem nhiều mua ít | `funnel__product` | cờ `is_high_view_low_buy`: lượt xem cao, tỷ lệ xem→mua thấp ⇒ xem lại giá, ảnh, mô tả |

**Đang thấy:** CR UK 2,77 %, US 2,47 %, BR 2,20 %, VN 1,76 %. Ở VN desktop và mobile gần như bằng nhau (1,82 % và 1,76 %), nên CR thấp của VN không do thiết bị.

## 4. Hành trình và phân khúc khách

**Dành cho:** CRM. **Trả lời:** khách giá trị là ai, nhóm nào sắp rời bỏ, khách đến từ đâu và mất bao lâu để mua.

| Chart | Nguồn | Cách tính / Đọc thế nào |
|---|---|---|
| Khách có đơn, Chi tiêu TB, Khách mua lại, Khách có khiếu nại | `journey__customer_360` | mua lại = khách ≥ 2 đơn ÷ khách có đơn |
| Phân khúc RFM | `journey__customer_360` | R (lần mua gần nhất), F (số đơn), M (tổng chi), chấm điểm 1–5 **trong từng thị trường** rồi gán phân khúc |
| Doanh thu theo phân khúc RFM | `journey__customer_360` | `SUM(total_spend_usd)` chồng theo thị trường |
| Nguồn chạm đầu tiên của đơn | `journey__path_to_purchase` | kênh của phiên đầu tiên của khách trước khi mua (chỉ đơn có clickstream) |
| Số ngày từ phiên đầu đến khi mua | `journey__path_to_purchase` | TB số ngày và số phiên trước lần mua |
| Top 25 khách theo chi tiêu | `journey__customer_360` | kèm phân khúc, số ngày kể từ lần mua cuối, số ticket, sao TB |

Ý nghĩa phân khúc:

| Phân khúc | Nghĩa | Hành động gợi ý |
|---|---|---|
| `champions` | mua gần đây, nhiều, chi nhiều | giữ chân, ưu đãi VIP |
| `loyal` | mua đều | bán thêm |
| `new_promising` | mới mua gần đây | chăm sóc để mua lần 2 |
| `need_attention` | trung bình, đang chững | nhắc nhở |
| `at_risk` | từng tốt, lâu không mua | kéo lại |
| `hibernating` | lâu, ít, chi thấp | chiến dịch giá rẻ hoặc bỏ qua |
| `no_purchase` | có tài khoản nhưng chưa mua | |

**Đang thấy:** loyal 22,2 k, hibernating 18,1 k, champions 17,9 k, new_promising 17,5 k, need_attention 17,2 k, at_risk 17,2 k, no_purchase 5,3 k. Tỷ lệ mua lại chỉ **8,2 %** vì khách Olist gần như chỉ mua một lần (đặc điểm của dữ liệu Olist).

## 5. Tiếng nói khách hàng

**Dành cho:** CSKH, chất lượng sản phẩm. **Trả lời:** khách khen/chê gì, nhóm hàng nào bị chê, giao trễ ảnh hưởng thế nào, khách hỏi gì.

Review gồm: 4,58 triệu review Amazon (tiếng Anh, không gắn đơn, `market = EXT`), 99 k review Olist (tiếng Bồ Đào Nha, gắn đơn), review shop (gắn đơn). Dataset ảo `v_review_thang` chỉ lấy review từ 2015.

| Chart | Nguồn | Cách tính / Đọc thế nào |
|---|---|---|
| Số review, Điểm TB, % review tiêu cực | `v_review_thang` | tiêu cực **theo sao** (1–2 sao) |
| Ticket CSKH | `cx__tickets_daily` | |
| Review theo tháng và cảm xúc (từ sao) | `v_review_thang` | cột chồng positive (4–5★) / neutral (3★) / negative (1–2★) |
| Review theo nguồn | `v_review_thang` | Amazon chiếm ~98 % |
| Danh mục bị chê nhiều | `v_review_thang` | sắp theo % tiêu cực |
| Giao trễ ảnh hưởng đánh giá | `cx__late_delivery_impact` | đơn chia theo số ngày trễ: on_time, 1–3, 4–7, >7 |
| Cảm xúc theo mô hình và nguồn | `v_review_thang` | cảm xúc **theo nội dung** do mô hình chấm: M1 cho tiếng Anh, từ điển `lexicon-pt` cho Olist. "chưa chấm" = chưa có điểm hoặc review không chứa từ nào trong từ điển |
| Review lệch sao ↔ nội dung | `v_review_thang` | sao cao mà nội dung chê, hoặc sao thấp mà khen; trên review đã chấm |
| Điểm cảm xúc TB (−1…1) | `v_review_thang` | xác suất tích cực − xác suất tiêu cực |
| Chủ đề phàn nàn theo danh mục | `cx__complaint_topics` | mô hình LDA (M4) trên review 1–2 sao của 10 danh mục nhiều review nhất: mỗi danh mục 5 chủ đề, từ đặc trưng, số review, một review ví dụ |
| Ticket theo intent | `cx__tickets_daily` | intent do M2 đoán (track_order, delivery_period, cancel_order…) |
| Mức khẩn cấp ticket | `cx__tickets_daily` | cao / vừa / thấp theo luật trong job silver support (từ khoá gấp, dấu "!", chữ viết hoa) |

**Đang thấy:** 4,18 tr review, 4,12★, 17 % tiêu cực; lệch sao ↔ nội dung 6,4 %; điểm cảm xúc TB 0,36. Bảng giao trễ BR rất rõ: đúng hạn 4,29★ (9 % tiêu cực), trễ 1–3 ngày 3,29★ (32 %), trễ hơn 7 ngày **1,70★ (79 % tiêu cực)**. Danh mục bị chê nhiều nhất: electronics 22,7 %, pets 20,7 %, food_drinks 20,6 %.

**Cẩn thận:** "% tiêu cực" ở hàng KPI tính theo **sao**, còn chart "Cảm xúc theo mô hình" tính theo **nội dung**. Hai con số khác nhau là bình thường; phần chênh chính là "review lệch".

## 6. Giao hàng và trả hàng

**Dành cho:** vận hành, logistics. **Trả lời:** giao nhanh không, vùng nào hay trễ, hàng gì bị trả, đơn kẹt ở đâu.

| Chart | Nguồn | Cách tính / Đọc thế nào |
|---|---|---|
| Đơn đã giao, Số ngày giao TB, % giao trễ, Giá trị trả hàng | `ops__delivery_sla`, `ops__returns` | ngày giao = giao − mua; trễ = giao sau ngày hẹn |
| Số ngày giao TB và P90 theo tháng | `ops__delivery_sla` | P90: 90 % đơn giao trong số ngày này (lấy max các vùng) |
| % giao trễ theo vùng | `ops__delivery_sla` | chỉ vùng có ≥ 100 đơn đã giao |
| Trả hàng theo danh mục | `ops__returns` | UK: hoá đơn huỷ khớp được hoá đơn gốc; shop: phiếu trả |
| Lý do trả hàng hàng đầu | `ops__returns` | chỉ shop có lý do |
| Trạng thái đơn hiện tại | `ops__order_lifecycle` | BR và shop |
| Thời gian xử lý đơn | `ops__order_lifecycle` | giờ TB ở mỗi trạng thái: chờ thanh toán → chờ giao vận → đang giao |
| Đơn đổi trạng thái lùi | `ops__order_lifecycle` | trạng thái đi ngược (vd shipped → paid): dấu hiệu dữ liệu lỗi |

**Đang thấy:** BR giao TB 12,6 ngày, trễ 6,8 %. VN/US hiện 0,7 ngày và 0 % trễ vì đơn sống mới 1–2 ngày, chỉ đơn giao nhanh đã kịp "giao". Có **1.382 đơn đổi trạng thái lùi**, tất cả là đơn Olist (BR): dữ liệu gốc có mốc thời gian sai thứ tự (vd ngày giao vận trước ngày duyệt đơn). Silver giữ nguyên và gắn cờ `R-OSE-01`; đơn shop hiện không có ca nào.

## 7. Chất lượng dữ liệu và độ tươi

**Dành cho:** đội dữ liệu. **Trả lời:** dữ liệu có mới không, có khớp không, hệ thống bắt được lỗi không. **Xem dashboard này trước khi tin số ở dashboard khác.**

| Chart | Nguồn | Cách tính / Đọc thế nào |
|---|---|---|
| Bảng đúng hạn | `dq__freshness` | bảng silver cập nhật trong hạn ÷ tổng. Hạn: sự kiện 30 phút, phiên 60 phút, đơn/dòng hàng/lịch sử trạng thái shop 120 phút, ticket/review/sản phẩm/tỷ giá 1 ngày; Olist, UCI là lịch sử nên không xét |
| Đối soát đạt | `dq__reconciliation` | % (ngày × thị trường × kiểm tra) đạt |
| Dòng bị luật DQ chạm | `dq__daily` | tổng dòng có cờ chất lượng |
| Kịch bản lỗi bắt được | `v_dq_kich_ban_moi_nhat` | trong lượt generator mới nhất: số kịch bản lỗi đã chèn mà hệ thống bắt được |
| Độ tươi các bảng silver | `dq__freshness` | phút kể từ lần cập nhật, hạn mục tiêu, đạt/không |
| Lỗi chèn và phát hiện | `v_dq_kich_ban_moi_nhat` | mỗi kịch bản: số dòng đã chèn, tìm thấy, bắt được, tỷ lệ |
| Dòng bị chạm theo luật DQ | `dq__daily` | top 20 luật |
| Đối soát chưa đạt | `dq__reconciliation` | chỉ dòng không đạt, kèm ghi chú |

Ba kiểm tra đối soát:

| Kiểm tra | Ý nghĩa | Không đạt nghĩa là |
|---|---|---|
| `purchase_has_order` | mỗi sự kiện purchase trên web có đơn trong `ecom__orders` | đơn chưa nạp kịp (lệch giờ giữa Kafka và DB), hoặc lỗi mồ côi cố ý chèn |
| `order_value_usd_consistent` | `order_value_usd = order_value_local × fx_rate_to_usd` (±0,01) | sai tỷ giá hoặc làm tròn |
| `shop_status_history_matches_order` | trạng thái cuối trong lịch sử = trạng thái trên đơn | mất sự kiện trạng thái |

**Đang thấy:** 100 % bảng đúng hạn; đối soát đạt 99,8 % (3 ngày `purchase_has_order` lệch, do đơn đến trễ); 8/8 kịch bản lỗi chèn đều bắt được.

**Khi chỉ số đỏ:** xem [tra-cuu-su-co.md](tra-cuu-su-co.md).

## 8. Mô hình ML

**Dành cho:** đội dữ liệu, người chấm đồ án. **Trả lời:** mô hình học từ gì, tốt đến đâu, đang dự đoán gì.

| Chart | Nguồn | Đọc thế nào |
|---|---|---|
| Tập huấn luyện theo bài toán và split | `v_ml_tap_huan_luyen` | số mẫu train/test/valid của M1, M2, M3 |
| M1: phân bố nhãn cảm xúc | như trên | lệch lớp (positive gấp 4 lần negative) ⇒ khi học M1 lấy cân bằng 60 k/lớp |
| M2: nhóm intent | như trên | 11 nhóm intent của Bitext |
| M3: danh mục sản phẩm | như trên | 15 danh mục từ tiêu đề Amazon |
| Tỷ lệ phiên có mua theo thiết bị / theo giờ | `ml__session_features` | đặc trưng đầu vào của M5 |
| Độ chính xác M2 trên ticket thật | `ml__ticket_intent_eval` | intent M2 đoán so với nhãn thật trong manifest của generator: 94–97 % |
| Các lần huấn luyện | `v_ml_model_runs` | mỗi dòng một lần học: F1/accuracy (M1–M3), AUC (M5), precision@10 (M6). `is_active = true` là bản đang dùng |
| M5: đặc trưng quan trọng | `ml__m5_feature_importance` | số lần thêm giỏ chiếm 66 % ⇒ thêm giỏ là tín hiệu mua mạnh nhất |
| M5: tỷ lệ mua thật theo nhóm điểm | `v_m5_nhom_diem` | phiên 3 ngày gần nhất chia theo điểm mô hình 0–0,1 … 0,9–1. **Cột tăng dần đều là mô hình xếp hạng tốt** (0,1 % → 99 %) |
| M6: sản phẩm được gợi ý cho nhiều khách nhất | `v_reco_top_sp` | sản phẩm xuất hiện nhiều nhất trong top 10 gợi ý |
| M6: sản phẩm tương tự | `v_reco_tuong_tu` | 30 sản phẩm nhiều tương tác nhất, mỗi cái kèm 3 sản phẩm gần nhất (điểm cosine trong ngoặc) |

Cách hiểu chỉ số:

| Chỉ số | Nghĩa | Hiện tại |
|---|---|---|
| F1 macro (M1) | trung bình F1 của 3 lớp, không thiên lớp đông | 0,766 |
| AUC (M5) | xác suất mô hình xếp một phiên có mua cao hơn một phiên không mua; 0,5 là đoán bừa | 0,976 |
| AUC-PR (M5) | như AUC nhưng tập trung vào lớp hiếm (mua chỉ 2,1 %) | 0,58 (đoán bừa = 0,02) |
| precision@10 (M6) | trong 10 gợi ý, bao nhiêu món khách thực sự tương tác (trên phần dữ liệu giấu đi) | 0,078, gấp 3 lần gợi ý "bán chạy nhất" (0,025) |

Chi tiết mô hình: [thiet-ke-he-thong.md §8](thiet-ke-he-thong.md#8-học-máy).
