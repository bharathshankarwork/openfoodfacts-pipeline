# Design Doc — Open Food Facts Data Platform

## Source
## Target schema / grain of each table
## Refresh frequency
## Where the LLM layer adds value
## Where the LLM layer does NOT add value
I deliberately do not use Claude to classify nutritional values such as sugar, fat, or salt levels, since these are already provided as clean numeric fields (e.g. sugars_100g). Classifying these into categories like 'high sugar' is a simple threshold rule, and using an LLM here would add cost, latency, and unpredictability with no accuracy benefit over deterministic logic.
## What "done" looks like
## Known risks
