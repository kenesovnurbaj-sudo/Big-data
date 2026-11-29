"""Text normalisation rules shared by Spark jobs and the online app.

The SAME ordered regex rules are compiled into Spark column expressions
(`clean_col`, `normalize_col`) for distributed batch processing and into plain
Python (`clean_text`, `normalize_text`) for unit tests and single-query paths,
so training-time and serving-time preprocessing cannot drift apart.
Pure Python: importing this module does not require PySpark.
"""
from __future__ import annotations

import re

LABELS = ["World", "Sports", "Business", "Sci/Tech"]          # label = class_index - 1
CLASS_INDEX_TO_CATEGORY = {i + 1: name for i, name in enumerate(LABELS)}
CATEGORY_DESCRIPTIONS = {
    "World": "International news, politics, conflicts and diplomacy",
    "Sports": "Competitions, teams, athletes and results",
    "Business": "Companies, markets, economy and finance",
    "Sci/Tech": "Science, technology, internet and computing",
}

# AG News is scraped HTML: escaped tags, numeric entities and '\' line markers.
# Order matters. (pattern, replacement) — patterns are valid in Java AND Python regex.
CLEAN_RULES: list[tuple[str, str]] = [
    (r"&lt;.*?&gt;", " "),          # escaped HTML tags  &lt;b&gt; ... &lt;/b&gt;
    (r"<[^>]+>", " "),              # real HTML tags
    (r"&?#39;", "'"),               # apostrophe entity  (it#39;s)
    (r"&?#36;", "$"),               # dollar entity      (#36;5 million)
    (r"&?quot;", '"'),
    (r"&amp;", "&"),
    (r"&(lt|gt|nbsp);", " "),
    (r"&?#\d+;", " "),              # any other numeric entity
    (r"\\", " "),                   # literal backslash used as a line break marker
    (r"(https?://|www\.)\S+", " "), # URLs
    (r"\s+", " "),
]

NORMALIZE_PATTERN = r"[^a-z0-9]+"   # applied after lower-casing

# Wire-service source: title suffix "(Reuters)" or description prefix "AFP - ".
SOURCE_TITLE_PATTERN = r"\(([A-Za-z][A-Za-z.&' ]{1,30})\)\s*$"
SOURCE_DESC_PATTERN = r"^([A-Z][A-Za-z.]+(?: [A-Z][A-Za-z.]+){0,2}) - "

STOPWORDS = frozenset("""
a about above after again against all am an and any are as at be because been before being below
between both but by can could did do does doing down during each few for from further had has have
having he her here hers herself him himself his how i if in into is it its itself just me more most
my myself no nor not now of off on once only or other our ours ourselves out over own s same she
should so some such t than that the their theirs them themselves then there these they this those
through to too under until up very was we were what when where which while who whom why will with
would you your yours yourself yourselves new says said reuters ap afp
""".split())


# ----------------------------------------------------------------- Python side
_COMPILED = [(re.compile(p), r) for p, r in CLEAN_RULES]
_NORM = re.compile(NORMALIZE_PATTERN)


def clean_text(s: str | None) -> str:
    """Readable cleaned text (keeps case and punctuation)."""
    if not s:
        return ""
    for rx, rep in _COMPILED:
        s = rx.sub(lambda _m, r=rep: r, s)   # lambda => replacement taken literally
    return s.strip()


def normalize_text(s: str | None) -> str:
    """Lower-case alphanumeric tokens separated by single spaces (TF-IDF input)."""
    return _NORM.sub(" ", clean_text(s).lower()).strip()


def tokenize(s: str | None, drop_stopwords: bool = True) -> list[str]:
    toks = [t for t in normalize_text(s).split(" ") if len(t) > 1]
    return [t for t in toks if t not in STOPWORDS] if drop_stopwords else toks


def extract_source(title: str | None, description: str | None) -> str:
    m = re.search(SOURCE_TITLE_PATTERN, title or "")
    if m:
        return m.group(1).strip()
    m = re.search(SOURCE_DESC_PATTERN, description or "")
    return m.group(1).strip() if m else "unknown"


def build_text(title: str, description: str) -> str:
    t, d = clean_text(title), clean_text(description)
    return f"{t}. {d}" if t and d else (t or d)


# ------------------------------------------------------------------ Spark side
def _java_replacement(rep: str) -> str:
    """Escape a literal replacement for java.util.regex (\\ and $ are special)."""
    return rep.replace("\\", "\\\\").replace("$", "\\$")


def clean_col(col):
    from pyspark.sql import functions as F
    for pat, rep in CLEAN_RULES:
        col = F.regexp_replace(col, pat, _java_replacement(rep))
    return F.trim(col)


def normalize_col(col):
    """Expects an already cleaned column."""
    from pyspark.sql import functions as F
    return F.trim(F.regexp_replace(F.lower(col), NORMALIZE_PATTERN, " "))


def source_col(title_col, desc_col):
    from pyspark.sql import functions as F
    from_title = F.regexp_extract(title_col, SOURCE_TITLE_PATTERN, 1)
    from_desc = F.regexp_extract(desc_col, SOURCE_DESC_PATTERN, 1)
    return (F.when(from_title != "", F.trim(from_title))
             .when(from_desc != "", F.trim(from_desc))
             .otherwise(F.lit("unknown")))


def text_col(title_col, desc_col):
    from pyspark.sql import functions as F
    return (F.when((title_col != "") & (desc_col != ""), F.concat_ws(". ", title_col, desc_col))
             .otherwise(F.concat_ws("", title_col, desc_col)))
