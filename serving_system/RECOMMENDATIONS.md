# Olist recommendation system: AI engineering plan

## Goal and MVP

Recommend related products using the Olist purchase data already planned for the lakehouse. Start with **frequently bought together** for a product or basket; add next-purchase recommendations for returning customers only after measuring whether enough repeat histories exist. Show product IDs and known categories when product names are unavailable. This is a historical-data demonstration, not a live storefront or an inventory-aware system.

The [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) contains anonymized orders from 2016–2018. Product records have categories and physical attributes, but `product_name_lenght` and `product_description_lenght` are lengths, not product text; there are no product descriptions or names to embed. Orders include purchases, not views, clicks, carts, inventory, or exposure history. Prices and freight are historical. Review text and ratings belong to orders and cannot be confidently attributed to an individual product in a multi-product order. The dataset card lists a CC BY-NC-SA 4.0 license; check it before commercial use.

## Data contract and ownership

The data flow team owns ingestion and silver/gold transformations. The AI/serving owner specifies the feature contract, trains and evaluates candidate models, owns serving and provider integrations, and monitors their behavior. Coordinate table grants with the infrastructure owner: serving users are designed to read gold data, not to write shared bronze, silver, or gold tables.

The current Olist P0 Spark job produces orders and items; it explicitly lacks customer identity and the customers/products models. [The broader gold design](../data_flow/data_design/05-gold-theo-chu-de.md) describes recommendation and search tables as plans, not currently implemented services. Agree on these inputs before implementation:

| Input | Grain and required fields | Notes |
| --- | --- | --- |
| Interactions | customer × order × product: `customer_unique_id`, `order_id`, `product_id`, purchase timestamp, status | `orders.customer_id` joins customers; `customer_unique_id` identifies a customer across orders. Preserve event timestamps and deduplicate products within a basket. |
| Products | one row per product: ID, category, available physical attributes | Category names can be translated with the supplied category translation table. No invented names or images. |
| Historical features | product × feature snapshot time | Prior purchase and co-purchase counts, category and price summaries. Materialize from information available before the snapshot. |
| Recommendation output | request/customer or seed product × recommended product × rank | Include model/version, as-of time, score and reason/evidence. Expose only authorized records. |

Keep the existing gold `reco__*` naming and coordinate exact schemas with the data team. Materialized aggregate interactions are useful for serving, but retain timestamped events separately for reproducible evaluation. Derived artifacts and any model registry must follow agreed ownership; do not let a serving account write gold. Synthetic events, if introduced later, must be marked and evaluated separately.

## Recommendation pipeline

1. **Profile:** quantify repeated customers, orders with multiple distinct products, item/category coverage, nulls and time distribution before choosing models.
2. **Candidates:** compute product co-occurrence within previous orders; back off to same-category popular products, then global popularity. Require minimum support for co-occurrence and measure candidate coverage. For returning users, optionally seed from earlier purchases.
3. **Ranking:** combine normalized, validated co-purchase strength, category match and past popularity. Tune weights on a validation interval; control duplicates and category concentration. Decide whether repeat products are permitted per use case.
4. **Serve:** a `serving-` API reads approved feature tables and returns product IDs, category, score, reason code, evidence and snapshot time. Handle no-history/no-match cases with a fallback. Historical price is not a current offer; do not imply availability or generate product names.
5. **Later experiments:** compare implicit ALS with the baselines only if the measured interaction density justifies it. Add features from reviews only when their timestamps and order-level attribution are respected. No model should infer clicks or cart activity from a purchase.

## Embeddings and LLMs

Use provider embedding APIs for category/known-attribute matching only as an experiment: products in the same category have little text to distinguish them. Rich semantic retrieval needs a separately licensed catalog with actual titles/descriptions and a reliable product ID mapping. When it exists, version the embedding model, dimensions, text hash and snapshot date; index only approved data, and rebuild vectors on model or document changes.

Use an LLM behind the backend to translate natural-language requests into structured category/constraints, and optionally explain **retrieved** recommendations from reason codes and evidence. Validate its output and never let it invent names, availability, prices, review claims or product IDs. Provider keys stay in server-side configuration; decide which review text or identifiers may be sent to external APIs before sending them. The local Gemini chat API implements the `messages`/`reply` contract and can be tested independently of the recommendation service. Catalog retrieval and ranking are separate milestones.

## Offline evaluation

Use chronological train, validation and test intervals and build every feature snapshot using data available strictly before the prediction time. Define status/eligibility as known at that time: delivery and reviews occur after purchase. For products, define and document the historical candidate eligibility proxy; the dataset does not reveal actual inventory or exposure.

Evaluate separately:

- **Basket completion:** hide a product from a held-out multi-product order and rank it using the remaining items; prevent that basket from entering training. This tests basket completion, not future purchase uplift.
- **Next purchase:** for eligible returning customers, use earlier purchases to predict a later held-out order. Report the number/fraction of eligible customers and the subset with a valid target; this population is not representative of all shoppers.

Compare global popularity, category popularity, co-purchase, and hybrid on the same candidates using Hit Rate@10, Recall@10 and NDCG@10; report candidate coverage, catalog coverage, fallback rate and per-segment results. Tune on validation, then evaluate once on the test window. Unobserved items are not proven negatives. Offline metrics cannot establish conversion uplift without exposure logging and an online experiment.

## Delivery sequence

1. Agree with the data team on source availability, silver keys, gold views, permissions and the as-of definition. Run a data profile and publish counts.
2. Implement reproducible event and product feature tables, then a chronological evaluation dataset.
3. Build popularity and co-purchase baselines; compare and document results before adding ALS or embeddings.
4. Add the serving API, reason codes, tests, per-request metrics, and a fallback. Connect the existing frontend using its documented API contract.
5. Add provider-backed query understanding and grounded explanations after reviewing credentials, data sharing, cost, timeouts and fallback behavior.
6. When actual event collection exists, log consented exposures and outcomes and assess online behavior separately from historical offline metrics.

Track recommendation latency/error/fallback rate, input and feature freshness, product coverage, model version, provider failures and token cost. Do not log secrets or raw customer prompts by default. The UI currently has no authenticated backend; shared access requires authentication, authorization and appropriate data handling before exposing customer-specific results.
