"""NewsLens — news classification and semantic search on a distributed lakehouse.

Pipeline: AG News CSV -> HDFS (raw zone) -> Spark (clean/dedup/join) -> Iceberg
(silver/gold tables) -> Spark MLlib + embeddings -> semantic search / Streamlit.
"""
__version__ = "1.0.0"
