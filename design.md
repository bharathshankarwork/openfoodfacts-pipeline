# Design Doc — Open Food Facts Data Platform

## Source
The pipeline uses the Open Food Facts API and bulk data export. The API returns
JSON with no authentication required. For ingestion, we use a hybrid approach:
the bulk CSV/JSONL export for the initial backfill (as recommended by Open Food
Facts for pulling more than a few hundred products, to avoid overloading their
live API), and the live API for smaller incremental pulls afterward, where retry
and idempotency logic actually matter. The data is crowdsourced and genuinely
messy — for example, allergen information appears both as unreliable free text
(the `allergens` field) and as a partially-normalized tag list (`allergens_tags`).
Language is also inconsistent: the `en:` prefix on tag IDs is just Open Food
Facts' internal taxonomy naming convention, not an indicator of language — the
actual language a product was entered in is given by the `lc` field. The
pipeline scopes ingestion to English-language entries using the `lc` field
rather than tag prefixes, since evaluating LLM-enriched output by hand later
requires being able to read the source text.
## Target schema / grain of each table
Raw layer lands the API/bulk response as received, untouched. Staging types,
renames, and cleans one row per source record. Marts contains a single
`products` table, grain = one row per product (keyed by barcode/`code`),
including nutrition fields, category, allergen, and LLM-enriched columns.
`countries_tags` is kept as a list field on the product row for optional
filtering, rather than exploded into one row per product per country, since
the project's questions are about overall nutrition/ingredient profile, not
country-level breakdowns.
## Refresh frequency
Raw layer lands the API/bulk response as received, untouched. Staging types,
renames, and cleans one row per source record. Marts contains a single
`products` table, grain = one row per product (keyed by barcode/`code`),
including nutrition fields, category, allergen, and LLM-enriched columns.
`countries_tags` is kept as a list field on the product row for optional
filtering, rather than exploded into one row per product per country, since
the project's questions are about overall nutrition/ingredient profile, not
country-level breakdowns.

## Where the LLM layer adds value
The LLM layer adds value to the categories_tag, which Open Food Facts stores as an inconsistent array of overlapping tags at different specificity levels, sometimes mixing different languages. A rule-based mapping would require maintaining a brittle lookup table across every possible tag combination and language variant, and would break unseen tags. The local LLM instead classifies each product's raw array into one clean category from a small fixed set, producing a consistent field usable for filtering and aggregation in the marts layer.
## Where the LLM layer does NOT add value

I deliberately do not use Claude to classify nutritional values such as sugar, fat, or salt levels, since these are already provided as clean numeric fields (e.g. sugars_100g). Classifying these into categories like 'high sugar' is a simple threshold rule, and using an LLM here would add cost, latency, and unpredictability with no accuracy benefit over deterministic logic.
## What "done" looks like
## Known risks
