-- Dữ liệu huấn luyện M1 (cảm xúc 3 lớp) từ review Amazon thật (data_design/03 §6): nhãn từ rating (1–2 negative,
-- 3 neutral, 4–5 positive); bỏ review dính R-REV-02/03 (rỗng, quá ngắn/spam); review shop sinh từ Amazon nên không dùng
-- (tránh rò dữ liệu). split ổn định theo hash review_key: 80 % train, 10 % valid, 10 % test.
select
    review_key,
    product_key,
    language,
    concat_ws('. ', title, body)                                                   as text,
    case when rating <= 2 then 'negative' when rating = 3 then 'neutral' else 'positive' end as label,
    rating,
    case when mod(abs(from_big_endian_64(xxhash64(to_utf8(review_key)))), 10) < 8 then 'train'
         when mod(abs(from_big_endian_64(xxhash64(to_utf8(review_key)))), 10) = 8 then 'valid'
         else 'test' end                                                            as split,
    current_timestamp                                                               as _gold_ts
from {{ source('silver', 'ecom__reviews') }}
where source_system = 'amazon'
  and not is_synthetic
  and body is not null
  and not contains(dq_flags, 'R-REV-02')
  and not contains(dq_flags, 'R-REV-03')
