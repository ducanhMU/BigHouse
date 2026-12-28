-- Dữ liệu huấn luyện M2 (intent 27 lớp) từ Bitext; split ổn định theo hash kb_key (80/10/10).
select
    kb_key,
    question_example                                                                as text,
    intent,
    intent_group,
    case when mod(abs(from_big_endian_64(xxhash64(to_utf8(kb_key)))), 10) < 8 then 'train'
         when mod(abs(from_big_endian_64(xxhash64(to_utf8(kb_key)))), 10) = 8 then 'valid'
         else 'test' end                                                            as split,
    current_timestamp                                                               as _gold_ts
from {{ source('silver', 'ecom__support_kb') }}
