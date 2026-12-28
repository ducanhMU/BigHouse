-- 1 dòng = 1 intent: vài câu hỏi mẫu + câu trả lời mẫu (Bitext) cho chatbot trả lời CSKH. Câu trả lời mẫu = câu trả lời
-- của câu hỏi ngắn nhất (thường là câu chuẩn nhất); chỗ trống kiểu Order Number (hai ngoặc nhọn) giữ nguyên để chatbot điền.
select
    intent,
    max(intent_group)                                                             as intent_group,
    count(*)                                                                      as n_examples,
    slice(array_agg(question_example order by length(question_example), kb_key), 1, 5) as question_examples,
    min_by(answer_template, length(question_example))                             as answer_template,
    current_timestamp                                                             as _gold_ts
from {{ source('silver', 'ecom__support_kb') }}
group by 1
