-- Dữ liệu huấn luyện M3 (danh mục từ tên sản phẩm): tiêu đề Amazon -> category_l1 (ánh xạ tay qua seed).
select
    product_key,
    title,
    category_l1,
    case when mod(abs(from_big_endian_64(xxhash64(to_utf8(product_key)))), 10) < 8 then 'train'
         when mod(abs(from_big_endian_64(xxhash64(to_utf8(product_key)))), 10) = 8 then 'valid'
         else 'test' end  as split,
    current_timestamp     as _gold_ts
from {{ source('silver', 'ecom__products') }}
where source_system = 'amazon' and title is not null and category_l1 <> 'unknown'
