# Game of Thrones Side-Character Dialogue Analysis

![Python](https://img.shields.io/badge/Python-3-blue)
![pandas](https://img.shields.io/badge/pandas-analysis-150458)
![scikit-learn](https://img.shields.io/badge/scikit--learn-TF--IDF-F7931E)
![Polars](https://img.shields.io/badge/Polars-data%20prep-007ACC)

What narrative jobs do secondary characters actually do through dialogue? This project analyzes **1,460 lines** from three *Game of Thrones* side characters — **Petyr Baelish**, **Samwell Tarly**, and **Theon Greyjoy** — across all eight seasons. Each line was manually annotated into one of eight topics (Information/Lore, Plans/Strategy/Advice, People, Trivial, Loyalty/Honour, Orders/Demands, War/Violence, Politics), then summarized with per-season distributions and TF–IDF term rankings.

The result: dialogue is dominated by **world-building and planning**, not action. Each character also shows a distinct discourse role that matches their arc.

📄 **[Read the full report (PDF)](report/writeup.pdf)** · 📓 **[View the analysis notebook](notebooks/got_side_character_dialogue_analysis.ipynb)**

## Key results

| Topic | Share of all annotated lines |
|---|---:|
| **Information/Lore** | **19.7%** |
| Plans/Strategy/Advice | 16.2% |
| People | 15.2% |
| Trivial | 11.6% |
| Loyalty/Honour | 10.8% |
| Orders/Demands | 10.3% |
| War/Violence | 8.1% |
| Politics | 8.0% |

| Character | Lines | Dominant topic | Role in the discourse |
|---|---:|---|---|
| **Petyr Baelish** | 449 | Plans/Strategy/Advice (25.2%) | Manipulator who steers others with advice and information |
| **Samwell Tarly** | 556 | Information/Lore (20.7%) | Lore-keeper and everyday, relatable expositor |
| **Theon Greyjoy** | 455 | Information/Lore (20.9%) | Arc-driven figure whose fate turns on information he holds |

**Takeaway:** these side characters function as **information channels** for the audience. Baelish weaponizes information, Tarly explains the world, and Theon’s major turning points are triggered by what he knows. War/Violence and Politics are among the *smallest* categories globally — the show uses these characters more for exposition and relationships than for depicting combat or overt political debate.

## Dataset and setup

- **Source:** a Kaggle *Game of Thrones* transcript with **23,911** chronologically ordered lines across eight seasons (release date, season, episode, title, character, dialogue). An earlier candidate dataset was rejected because of scene descriptions and inconsistent speaker labels.
- **Character selection:** characters were ranked by line count; we chose three secondary characters in the **400–600 line** range who appear across multiple seasons.
- **Annotation set:** **1,460 lines** total (Baelish 449, Tarly 556, Greyjoy 455), covering Seasons 1–8.
- **Coding process:** open coding on a random sample of 125 lines per character (Polars, seed 42) → shared eight-topic taxonomy → full manual annotation by multiple coders → majority label, with split decisions resolved by consensus.
- **Analysis:** topic shares by character and season; TF–IDF over dialogue text within each topic.

## Experiments

### 1. Global topic distribution by season

Across every season, **Information/Lore** is the largest topic, followed by Plans/Strategy/Advice and People. War/Violence and Politics stay comparatively small. Politics and planning rise in the mid-series (roughly Seasons 4–6); Trivial dialogue shrinks in the final seasons.

<p align="center">
  <img src="figures/global_topic_distribution.png" width="85%" alt="Global topic distribution per season for the three characters combined">
</p>

### 2. Character-level topic profiles

**Petyr Baelish.** Plans/Strategy/Advice dominates most seasons. People rises steadily from Season 4 onward. Politics is a stable mid-sized share; War/Violence is almost absent. He prefers advice and information over orders or threats.

<p align="center">
  <img src="figures/baelish_topic_distribution.png" width="85%" alt="Topic distribution for Petyr Baelish by season">
</p>

**Samwell Tarly.** Information/Lore leads in most seasons, with large People and Trivial shares. Politics and War/Violence stay minimal. The high Trivial share marks him as someone who also grounds scenes in everyday talk.

<p align="center">
  <img src="figures/tarly_topic_distribution.png" width="85%" alt="Topic distribution for Samwell Tarly by season">
</p>

**Theon Greyjoy.** The most season-to-season variation. Early seasons emphasize Loyalty/Honour and Orders/Demands; middle seasons shift toward People and War/Violence; later seasons return to Loyalty/Honour and planning as he rebuilds identity. Information he carries repeatedly reshapes his path.

<p align="center">
  <img src="figures/greyjoy_topic_distribution.png" width="85%" alt="Topic distribution for Theon Greyjoy by season">
</p>

### 3. TF–IDF terms by topic

TF–IDF highlights topic-specific vocabulary. Information/Lore surface terms such as *wall*, *ice*, *night*, and *dragonglass*. People is led by *reek* (Theon’s captive identity). Politics features *grace* (as in “your grace”). War/Violence ranks *white* and *walker* highly.

<p align="center">
  <img src="figures/tfidf_top_terms.png" width="85%" alt="Top 10 TF-IDF terms for each dialogue topic">
</p>

## Running it

**Locally:**

```bash
git clone https://github.com/SpeedyNarwhal/Game_of_Thrones_Side_Character_Dialogue_Analysis.git
cd Game_of_Thrones_Side_Character_Dialogue_Analysis
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
jupyter notebook notebooks/got_side_character_dialogue_analysis.ipynb
```

Annotated CSVs live under `data/Annotated/`. The character-selection notebook (`notebooks/character_selection.ipynb`) ranks speakers in the full transcript. Helper scripts in `scripts/` extract per-character lines and split annotated data by topic (Polars).

## Repository structure

```
├── notebooks/
│   ├── got_side_character_dialogue_analysis.ipynb  # Topic plots and TF–IDF, with outputs
│   └── character_selection.ipynb                   # Line counts used to pick characters
├── report/
│   └── writeup.pdf                                 # Full write-up (methods, discussion)
├── figures/                                        # Plots used in this README
├── data/
│   ├── Game_of_Thrones_Script.csv                  # Full transcript
│   ├── Annotated/                                  # Manually coded lines
│   ├── Categories/                                 # Same lines split by topic
│   ├── Open Coding Sample/                         # Random samples for typology
│   └── Original All Lines/                         # Per-character extracts
├── scripts/
│   ├── extract_characters.py                       # Filter / sample character lines
│   └── extract_category.py                         # Split annotations by topic
└── requirements.txt
```

## Team and contributions

This was a group project for McGill's COMP 370 (Introduction to Data Science), completed in January 2026.

- **Laurier Lefebvre:** open coding; dialogue annotation and label consolidation; writing for the introduction, topic definitions, discussion and conclusion.
- **Nicholas Milin:** data sampling for open coding; open coding and annotation; analysis; writing for the abstract, introduction, data, methods and TF–IDF sections; LaTeX conversion.
- **Yuzhe Wang:** data analysis; LLM-assisted category summaries; writing for the abstract, introduction, topic-distribution results and AI topic-summary section.

## References

- Game of Thrones script dataset (Kaggle), covering all eight seasons of the HBO series.
- Character background references for [Petyr Baelish](https://gameofthrones.fandom.com/wiki/Petyr_Baelish), [Samwell Tarly](https://gameofthrones.fandom.com/wiki/Samwell_Tarly) and [Theon Greyjoy](https://gameofthrones.fandom.com/wiki/Theon_Greyjoy) (A Wiki of Ice and Fire / Game of Thrones Wiki), as cited in the report.
