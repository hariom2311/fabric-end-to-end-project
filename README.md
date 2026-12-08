# Microsoft Fabric — End-to-End Project

Structured learning material for Microsoft Fabric, following the Medallion architecture pattern.

## Course Structure

| Day | Topic | Folder |
|---|---|---|
| Day 1 | Fabric Introduction, OneLake, Pricing, Trial Setup | [day1-fabric-introduction](day1-fabric-introduction/) |

## How to Use

- **`day1notes.md`** — full conceptual notes with diagrams and explanations
- **`day1practice.py`** — hands-on Spark code (run inside a Fabric notebook)
- **`day1problems.md`** — practice problems to reinforce the concepts
- **`day1interview.md`** — interview questions with detailed answers

## Prerequisites

- A Microsoft work or school account (for Fabric trial)
- Activate the 60-day free Fabric trial at `https://app.fabric.microsoft.com`

## Architecture We Build

```
External Sources
      |
Bronze Lakehouse  →  Silver Lakehouse  →  Gold Warehouse / Lakehouse
  (raw ingestion)      (clean, typed)       (aggregated, serve layer)
                                                      |
                                              Power BI Reports
                                            (Direct Lake mode)
```
