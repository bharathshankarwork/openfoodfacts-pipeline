# Open Food Facts Data Platform

## Overview

## Architecture

## How to Run

## Design Decisions

## Data Quality Approach
Test severity approach follows a simple rule: structural integrity checks(not_null and unique on code, the products-to-enrichment relationship, valid category values, and the sugars_100g physical range check) fail the build, since failure here means genuinely corrupted or broken data. The category null-rate check (fails if over 20% of products lack a classification) is set to warn rather than show an error. A temporarily elevated null rate is expected to behave when enrichment lags behind fresh ingestion, not necessarily a bug worth blocking the pipeline over.

## LLM Layer (cost, caching, evaluation)

## How I Used AI Tools

## Status Log

## Stage 0.0

What I built: A GitHub repo with a Python/data-project .gitignore, a containerised local Postgres database running via Docker Compose, secrets handled through a gitignored .env with a committed .env.example template, and a design doc scoping the source, schema grain, refresh cadence, and where the LLM layer will and won't be used.

What broke: Docker Desktop initially failed because WSL2 wasn't installed; my first .env file silently saved empty because I didn't hit save in Notepad, which caused Postgres to start with blank credentials; and git refused to commit until I set my identity with git config --global user.email/user.name.

What I learned: Docker containers only expose ports to localhost by default, so local dev databases aren't internet-exposed; .gitignore has to be verified with git status, not just trusted to exist; and picking a data grain (one row per product vs. per product-per-country) needs to be driven by the actual question I want to answer, not decided arbitrarily first.

## Stage 1.0

What I built: An ingestion script that pulls English-language breakfast products from Open Food Facts API, lands them raw into Postgres, automatically retries on failure with backoff, commits progress page-by-page and is safe to re-run without crashing or duplicating data.

## Stage 2.0

What I built: A dbt project connected to my local Postgres, with a staging model that types and cleans the raw JSON into proper columns, a marts model built on top for querying, an incremental materialisation on the staging layer, and auto-generated documentation with a lineage graph.

Improvements: dbt distinguishes between source() and ref() for the tables dbt itself builds. The distinction is what lets it construct the dependency graph automatically. Also, my incremental model has a real limitation. Since my ingestion script updates fetched_at on every upsert even when content hasn't changed, my incremental filter would still reprocess every row rather than only genuinely new ones.

## Stage 3.0

Quality triage: when a dbt test fails, the failure details (test name, error message, count of row failing) are automatically fed to a locally-hosted LLM (via Ollama), which generates a plain-English summary of what likely broke and why, written to triage_report.md. This is an assistive tool which helps a human quickly understand a failure without reading raw JSON, but it does not replace the dbt tests themselves, and no automated action is taken based on its output. Model and column description in the dbt project were first drafted using a locally-hosted LLM, and then manually reviewed and corrected for accuracy before being added to the schema files.


