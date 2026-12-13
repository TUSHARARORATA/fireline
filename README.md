<div align="center">

# FireLine

**Bushfire risk to every substation, in real time. NASA satellite heat, live wind and official fire incidents, joined to 2,821 substations by Confluent Flink. A Streaming Agent says what the control room should do, and a person decides.**

Confluent Streamhouse Builders Day 2026 · Kafka + Flink SQL + Streaming Agents + Real-Time Context Engine + Lightning Tables + managed HTTP Source connector

[**Open the live dashboard**](https://tushararorata.github.io/fireline/) ·
[**Watch the 2:46 demo on YouTube**](https://youtu.be/B5TFa9mHZWA) ·
[**Pitch deck**](docs/FireLine-Pitch.pptx) ·
[**Run data (JSON)**](docs/data)

<a href="https://youtu.be/B5TFa9mHZWA">
  <img src="docs/img/video-poster.jpg" alt="Watch the FireLine demo video on YouTube: satellite heat near substations in New South Wales and Victoria, scored by Flink and explained by a Streaming Agent" width="820">
</a>

<sub>▶ Click the picture to watch the demo on YouTube (2:46, with chapters and captions). The MP4 and captions file are also attached to the <a href="https://github.com/TUSHARARORATA/fireline/releases/tag/v1.0">v1.0 release</a>. Every frame is the real dashboard on the real run.</sub>

</div>

---

## Contents

1. [The problem](#1-the-problem)
2. [What FireLine does](#2-what-fireline-does)
3. [See it](#3-see-it)
4. [Try it in 60 seconds](#4-try-it-in-60-seconds)
5. [How it works](#5-how-it-works)
6. [Results on real data](#6-results-on-real-data)
7. [Project layout](#7-project-layout)
8. [Honest limits and next steps](#8-honest-limits-and-next-steps)
9. [Credits and data sources](#9-credits-and-data-sources)

---

## 1. The problem

Power lines and substations start some of the deadliest bushfires, and they do it on the worst fire days: hot, dry and windy.

| | |
|---|---|
| **5 of 11** | major fires on Black Saturday (7 Feb 2009, Victoria) were caused by failed electricity assets ([Royal Commission Final Report, Vol 2, ch 4](https://royalcommission.vic.gov.au/Commission-Reports/Final-Report/Volume-2/Chapters/Electricity-Caused-Fire.html)) |
| **119** | people died in one of them, the Kilmore East fire, started by a power line ([same report](https://royalcommission.vic.gov.au/Commission-Reports/Final-Report/Volume-2/Chapters/Electricity-Caused-Fire.html)) |
| **159 (92%)** | of the Black Saturday deaths were in fires caused by electricity assets, counting Murrindindi ([Victorian Government, Bushfire Mitigation Regulations 2023 RIS](https://www.vic.gov.au/sites/default/files/2023-03/Final-Electricity-Safety-(Bushfire-Mitigation)-Regulations-2023-Regulatory-Impact-Statement.pdf)) |
| **A$494.7M** | Kilmore East class action settlement, approved 23 Dec 2014; the network operator paid A$378.6M ([AusNet Services ASX release](https://www.ausnetservices.com.au/-/media/project/ausnet/corporate-website/files/about/news/kilmoreeastsettlementapproval.pdf)) |
| **85** | people died in the Camp Fire, California, 2018, started by a utility transmission tower ([Butte County DA report](https://www.buttecounty.net/DocumentCenter/View/1881/Camp-Fire-Public-Report---Summary-of-the-Camp-Fire-Investigation-PDF)) |
| **US$13.5B** | settlement for victims of three PG&E fire events, including the Camp Fire ([Fire Victim Trust](https://www.firevictimtrust.com/AboutTheTrust.aspx)) |

On a high fire-danger day the network's control room has to decide, asset by asset: **switch off** (and cut power to homes and hospitals), **send a crew to look**, or **keep watching**. The signals already exist: satellites see heat several times a day, weather models give wind every hour, and the fire services publish incidents. But they arrive in different places, in different formats, and **nobody joins them to the network's own assets** with the wind direction, fast enough to act.

## 2. What FireLine does

| Step | What happens |
|---|---|
| **Ingest** | Four real feeds go into Kafka: NASA FIRMS VIIRS satellite hotspots, 2,821 substations from OpenStreetMap, Open-Meteo wind and humidity (through a **managed HTTP Source connector**, every 15 minutes), and NSW RFS + VIC Emergency incidents. |
| **Measure (Flink SQL)** | Groups hotspots into 2 km heat sites per 6 hours, remembers how many of the last 7 days each site was hot (steelworks and gas plants are hot every day), joins the **wind at that moment** (temporal join), finds every substation within 10 km, and tests whether the heat is **upwind** of the asset. Each substation window gets a rule score from 0 to 10. |
| **Advise (Streaming Agent)** | For every window with score 4 or more, a Flink `CREATE AGENT` on Claude (hosted in Confluent) checks the **official incidents near the asset** and the **control room's earlier decisions** through the **Real-Time Context Engine** (MCP tool), and answers ISOLATE REVIEW, SEND PATROL, WATCH or NO ACTION with a plain-English reason. Hard safety gates are computed in Flink, and a SQL guardrail stops "isolate" unless the heat is within 3 km and upwind. |
| **Decide (Lightning Tables)** | The dashboard reads the results straight from Kafka-backed **Lightning Tables**. The operator presses Confirm or Dismiss; the decision is written back to a Kafka topic, and the agent reads it on its next run. |

## 3. See it

| Control-room dashboard | Isolate reviews only |
|---|---|
| ![FireLine dashboard: map of New South Wales and Victoria with substations at risk, and the agent's recommendations beside it](docs/img/dashboard.jpg) | ![The same dashboard filtered to isolate reviews](docs/img/dashboard-isolate.jpg) |
| **One recommendation, with its evidence** | **Architecture** |
| ![A recommendation card: action, measured evidence, the agent's reason and the next check, with Confirm and Dismiss buttons](docs/img/card.jpg) | ![Architecture: real feeds into Kafka, Flink SQL, the Streaming Agent with the Real-Time Context Engine, and the control room on Lightning Tables](docs/img/architecture.jpg) |

![Animated walk through the dashboard: filtering by action and scrolling the recommendations](docs/img/dashboard.gif)

## 4. Try it in 60 seconds

**No install:** open the [live dashboard](https://tushararorata.github.io/fireline/). It is a read-only copy of the real run (`docs/data/state.json`); every number on it came from Lightning Tables. It passes an axe-core WCAG 2.1 AA check on desktop and phone (`npm run a11y`).

**Run it yourself** (needs a Confluent Cloud environment with Flink, Schema Registry and Streaming Agents):

```bash
git clone https://github.com/TUSHARARORATA/fireline && cd fireline
cp .env.example .env            # fill in your Confluent Cloud keys
uv run --python 3.12 --no-project python scripts/run_sql.py sql/01_sources.sql
python3 feeds/fireline_feeds.py assets && python3 feeds/fireline_feeds.py backfill && python3 feeds/fireline_feeds.py replay
for f in sql/02_hotspot_exposure.sql sql/03_asset_fire_risk.sql sql/04_agent.sql sql/05_fire_actions.sql sql/06_weather_from_connector.sql; do
  uv run --python 3.12 --no-project python scripts/run_sql.py "$f"
done
python3 feeds/fireline_feeds.py live --every 600 &          # new hotspots and incidents every 10 minutes
python3 dashboard/server.py                                  # http://127.0.0.1:8020
```

The weather connector is `connectors/open-meteo-weather.json` (Confluent managed **HTTP Source V2**; put your keys in place of the `<...>` fields and create it with `confluent connect cluster create --config-file`). Tests: `uv run --python 3.12 --no-project --with pytest pytest -q tests`.

## 5. How it works

```mermaid
flowchart LR
  F[NASA FIRMS hotspots] --> K1[(fire_hotspots)]
  O[OpenStreetMap substations] --> K2[(grid_assets)]
  W[Open-Meteo] -->|managed HTTP Source connector| K3[(weather_raw)] -->|Flink| K4[(fire_weather)]
  A[NSW RFS + VIC Emergency] --> K5[(agency_incidents)]
  K1 --> E[hotspot_exposure<br/>6 h heat sites, 7-day heat memory,<br/>temporal join to wind, substations within 10 km]
  K4 --> E
  K2 --> E
  E --> R[asset_fire_risk<br/>rule score 0-10 per substation]
  R -->|score 4+| G[fire_actions<br/>AI_RUN_AGENT + SQL guardrail]
  G <-->|MCP tool| C[Real-Time Context Engine]
  C --- K5
  C --- D[(operator_decisions)]
  G --> L[Lightning Tables] --> UI[Control-room dashboard]
  UI -->|Confirm / Dismiss| D
```

- **Window first, then join.** Hotspots are grouped into 6-hour windows straight from the time-ordered source, before any join. Joins and OVER windows can release rows out of time order, and a later window would then drop them as late.
- **Heat memory, not a blocklist.** `COUNT(DISTINCT day) OVER (PARTITION BY site RANGE 7 DAYS)` learns which places are hot every day. No list of factories is typed in by hand.
- **Facts in SQL, judgement in the agent.** Distance, upwind test, weather thresholds and the rule score are computed in Flink and passed to the agent as facts. The agent adds what SQL cannot: reading the nearby incidents and the operators' past reasons, and writing a reason a person can check.
- **Guardrail after the agent.** If the agent says ISOLATE REVIEW but the heat is not within 3 km *and* upwind, SQL downgrades it to SEND PATROL. In this run the agent never needed it (0 downgrades).
- **The loop closes in Kafka.** Confirm and Dismiss are Avro records in `operator_decisions`. The agent's MCP tool queries that topic for the same substation before it answers.

### The same pipeline in Confluent Stream Lineage

Screenshot of Stream Lineage in the Confluent Cloud environment that ran FireLine (13 Dec 2026, last 24 hours: 10 topics, 50 applications). Click any image for full size.

[![Confluent Stream Lineage of FireLine: HTTP Source connector and producer, five source topics, the fireline-exposure and fireline-risk Flink statements, asset_fire_risk, the fireline-actions agent statements, fire_actions and fire_actions_after_feedback, and the consumer groups that serve them](docs/img/lineage/full.png)](docs/img/lineage/full.png)

| 1. Sources and ingest | 2. Flink: hotspot exposure |
|---|---|
| [![HTTP Source connector writing weather_raw, a Flink statement turning it into fire_weather, and the producer writing fire_hotspots, grid_assets, operator_decisions and agency_incidents](docs/img/lineage/1-sources.png)](docs/img/lineage/1-sources.png) | [![fire_weather, fire_hotspots and grid_assets feeding the fireline-exposure Flink statements into hotspot_exposure](docs/img/lineage/2-exposure.png)](docs/img/lineage/2-exposure.png) |
| **3. Flink: substation fire risk** | **4. Streaming Agent and outputs** |
| [![hotspot_exposure feeding the fireline-risk Flink statements into asset_fire_risk](docs/img/lineage/3-risk.png)](docs/img/lineage/3-risk.png) | [![asset_fire_risk feeding the fireline-actions agent statements into fire_actions, the feedback run into fire_actions_after_feedback, and the consumer groups that read them](docs/img/lineage/4-agent.png)](docs/img/lineage/4-agent.png) |

The `fireline-*` statements are the pipeline. Statements named `fl-peek-*` are short read-only queries used to inspect results, and the `task-env-…` consumer groups appear on exactly the topics with the Real-Time Context Engine and Lightning Tables switched on: they serve those topics to the agent and the dashboard.

## 6. Results on real data

Run of 6 to 12 December 2026 (UTC), New South Wales and Victoria. All numbers are in [`docs/data/results.json`](docs/data/results.json) and [`docs/data/feedback_proof.json`](docs/data/feedback_proof.json).

| What | Result |
|---|---|
| Inputs | 1,704 satellite hotspots · 2,821 substations · 22,000+ hourly weather rows for 112 weather cells · 99 official incidents |
| Flink | **1,496** substation windows scored, across **452** substations with heat within 10 km |
| Industrial heat | **687 windows (46%)** recognised as steady industrial heat (steelworks, gas plants) by the 7-day heat memory, and kept off the patrol list |
| Streaming Agent | **162** recommendations: **16** isolate reviews, **113** patrols, **33** watch |
| No official incident nearby | **72 of 129** isolate-or-patrol calls had no official incident nearby. Some are real unreported heat; some are industrial heat the 7-day memory had not learned yet (see limits), which is what the operator feedback loop is for |
| Agency matches | The agent found the matching official incident for the rest, for example NSW RFS *Wedderburn Rd, St Helens Park* bush fire beside Kentlyn Zone Substation |
| Guardrail | 0 downgrades: the agent kept to the hard gates on its own |
| **Feedback loop** | After the control room dismissed six substations beside the Port Kembla steelworks as "industrial heat", the agent re-ran on a later window: **patrols went from 5 to 3, and all 6 answers cited the operator's decision**. The three that kept a patrol had 14 to 17 hotspots upwind, which the agent treated as new evidence. |

**Measured, not assumed: are satellites faster than the fire service?** Not in settled areas. Of the 6 Victorian fires first reported in this period, 1 had a satellite hotspot within 3 km, and the agency had reported it 8.5 hours earlier. FireLine's value is not beating the fire service. It is **joining every signal to the network's own assets, with the wind, within seconds**, and covering heat that no agency has reported yet.

## 7. Project layout

| Path | What it is |
|---|---|
| `sql/01_sources.sql` | Kafka-backed tables: hotspots, substations, weather, incidents, operator decisions |
| `sql/02_hotspot_exposure.sql` | Heat sites, 7-day heat memory, temporal join to wind, grid join to substations |
| `sql/03_asset_fire_risk.sql` | Rule score per substation per 6 hours |
| `sql/04_agent.sql` | `CREATE MODEL`, `CREATE TOOL` (Real-Time Context Engine, MCP), `CREATE AGENT` |
| `sql/05_fire_actions.sql` | `AI_RUN_AGENT` on every window with score 4+, plus the SQL guardrail |
| `sql/06_weather_from_connector.sql` | Turns the connector's raw weather JSON into the `fire_weather` table |
| `sql/07_feedback_proof.sql` | The feedback-loop run behind `docs/data/feedback_proof.json` |
| `connectors/open-meteo-weather.json` | Managed HTTP Source V2 connector config (keys removed) |
| `feeds/fireline_feeds.py` | FIRMS, OpenStreetMap, Open-Meteo, NSW RFS and VIC Emergency readers; Avro / JSON Schema producer |
| `dashboard/server.py` | Lightning Tables queries, the Confirm / Dismiss endpoint, snapshot writer |
| `docs/` | Live dashboard (GitHub Pages), run data, images, deck |
| `scripts/` | SQL runner, Flink result peek, results, media, deck and accessibility scripts |
| `tests/` | Unit tests for the feed parsers and the dashboard summary |

## 8. Honest limits and next steps

**Limits**

- **Substations only.** Assets come from OpenStreetMap, which misses some sites. Poles and line spans are where most fires start; a network's own GIS would add them.
- **Satellites are a few passes a day.** VIIRS misses small, short or cloud-covered fires. Himawari geostationary data (every 10 minutes) is the next feed.
- **Cold start of the heat memory.** It needs 3 to 4 days of history to learn a plant. Port Kembla steelworks was recognised from 10 Dec, not on 8 Dec; some steel mill and refinery substations still reached isolate review. The operator feedback loop covers this gap.
- **Coarse weather.** Wind is per 0.5° cell (about 50 km). Distance is from the centre of each 2 km heat site.
- **Agency matching is a box search.** The agent sometimes matched structure fires near a substation; it says which incident it used, so a person can check.
- **Advice, not control.** FireLine never switches anything. Recommendations support the network's fire procedures and the operator decides.

**Next**

- Line corridors and outage history from a network's own systems; Fire Danger Rating and Total Fire Ban days as inputs.
- Tableflow to keep every recommendation and decision as an Iceberg audit trail.
- A pilot with a distribution network in NSW or Victoria.

## 9. Credits and data sources

- Satellite hotspots: [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) (VIIRS NOAA-20 / NOAA-21, Australia and New Zealand).
- Substations: © [OpenStreetMap](https://www.openstreetmap.org/copyright) contributors (ODbL), via the Overpass API.
- Weather: [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
- Incidents: [NSW Rural Fire Service](https://www.rfs.nsw.gov.au/) major incidents feed and [VIC Emergency](https://emergency.vic.gov.au/) public feed.
- Map: [Leaflet](https://leafletjs.com/) with OpenStreetMap tiles.
- Built on [Confluent Cloud](https://confluent.cloud/): Kafka, Schema Registry, Flink SQL, Streaming Agents, Real-Time Context Engine, Lightning Tables, managed connectors.

MIT licensed. See [LICENSE](LICENSE).
