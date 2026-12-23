-- 1 dòng = 1 sản phẩm có tên (Amazon/shop, UCI): văn bản để nhúng vector cho tìm kiếm ngữ nghĩa (data_design/05 §7).
-- doc_text = tiêu đề + thương hiệu + danh mục + đặc điểm + mô tả rút gọn + tóm tắt review; doc_hash để job nhúng
-- chỉ xử lý dòng đổi. markets: thị trường có bán (theo dòng hàng), Amazon chưa bán ở đâu thì 'EXT'.
with rv as (
    select product_key, count(*) as n_reviews, avg(rating) as avg_rating
    from {{ source('silver', 'ecom__reviews') }} where product_key is not null group by 1
),

ban as (
    select product_key, array_join(array_sort(array_distinct(array_agg(market))), ',') as markets
    from {{ source('silver', 'ecom__order_items') }} group by 1
),

d as (
    select
        p.product_key,
        coalesce(b.markets, p.market)                                           as markets,
        p.title, p.brand, p.category_l1, p.category_l2, p.main_image_url,
        coalesce(p.list_price_usd, cast(p.list_price_local * f.rate_to_usd as decimal(14, 2))) as price_usd,
        coalesce(rv.avg_rating, p.average_rating)                                as avg_rating,
        coalesce(rv.n_reviews, p.rating_number, 0)                               as n_reviews,
        concat_ws(' | ',
            p.title,
            case when p.brand is not null then concat('Brand: ', p.brand) end,
            concat('Category: ', coalesce(p.category_l1, 'unknown'), ' > ', coalesce(p.category_l2, 'unknown')),
            substr(p.features_text, 1, 600),
            substr(p.description_text, 1, 600),
            case when coalesce(rv.n_reviews, p.rating_number, 0) > 0
                 then format('%.1f stars from %d reviews', coalesce(rv.avg_rating, p.average_rating),
                             coalesce(rv.n_reviews, p.rating_number)) end
        )                                                                        as doc_text
    from {{ source('silver', 'ecom__products') }} p
    left join rv on rv.product_key = p.product_key
    left join ban b on b.product_key = p.product_key
    left join {{ source('silver', 'ecom__fx_rates') }} f
      on f.currency = 'GBP' and p.source_system = 'uci_retail'
     and f.rate_date = (select max(rate_date) from {{ source('silver', 'ecom__fx_rates') }})
    where p.title is not null
)

select
    d.*,
    to_hex(sha256(to_utf8(d.doc_text)))  as doc_hash,
    current_timestamp                    as _gold_ts
from d
