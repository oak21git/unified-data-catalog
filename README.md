---
title: Unified Data Catalog
emoji: 🏷️
colorFrom: blue
colorTo: purple
sdk: streamlit
sdk_version: 1.51.0
app_file: app.py
pinned: false
---

# Unified Data Catalog — Data Discovery & Governance

> Automated data cataloging, relationship discovery, and PII detection for CSV/Excel files

## 🚀 Features

- **Smart Data Profiling**: Auto-detect types, null percentages, PII patterns
- **Relationship Discovery**: Find potential joins across tables with confidence scoring
- **PII Protection**: Role-based masking for sensitive data
- **LLM Enrichment**: AI-powered column descriptions and semantic clustering
- **Multiple Exports**: CSV, JSON, Markdown, DuckDB persistence
- **Interactive Visualizations**: Network graphs of data relationships

## 📊 Supported Data Sources

- CSV files (with automatic encoding detection)
- Excel files (.xlsx, .xls)
- Multiple file upload support

## 🛠️ Installation & Local Development

```bash
# Clone repository
git clone [your-repo-url]
cd unified-data-catalog

# Install dependencies
pip install -r requirements.txt

# Run locally
streamlit run app.py
