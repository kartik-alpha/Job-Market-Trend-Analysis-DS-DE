"""
NLP Skill Extraction Engine
Provides robust text normalization, HTML stripping, regex-safe token boundary matching,
and deduplicated canonical skill extraction using 'config/skill_dictionary.json'.
Preserves technical tokens like 'C++', '.NET', 'CI/CD', 'Power BI', 'A/B Testing', 'R'.
"""

import os
import sys
import re
import json
import logging
from typing import List, Dict, Any, Set

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("NLPSkillExtractor")


class NLPSkillExtractor:
    """
    Regex and Token-Boundary NLP extractor for technical skills taxonomy.
    """

    def __init__(self, dictionary_path: str):
        self.dictionary_path = dictionary_path
        self.skills_taxonomy = self._load_taxonomy()
        self.compiled_rules = self._compile_rules()

    def _load_taxonomy(self) -> List[Dict[str, Any]]:
        """Load skills taxonomy from JSON dictionary."""
        if not os.path.exists(self.dictionary_path):
            raise FileNotFoundError(f"Skill dictionary not found at: {self.dictionary_path}")
        with open(self.dictionary_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data.get("skills", [])

    def _compile_rules(self) -> List[Dict[str, Any]]:
        """Compile regex expressions with case-insensitivity."""
        compiled = []
        for entry in self.skills_taxonomy:
            canonical = entry["canonical"]
            category = entry.get("category", "General")
            regex_str = entry.get("regex", "")
            if not regex_str:
                # Default escaped word boundary
                escaped = re.escape(canonical.lower())
                regex_str = rf"\b{escaped}\b"

            try:
                pattern = re.compile(regex_str, re.IGNORECASE)
                compiled.append({
                    "canonical": canonical,
                    "category": category,
                    "pattern": pattern
                })
            except re.error as err:
                logger.error(f"Failed to compile regex '{regex_str}' for skill '{canonical}': {err}")
        return compiled

    @staticmethod
    def normalize_text(text: str) -> str:
        """
        Normalize unstructured job description text:
        1. Strip HTML tags (e.g. <p>, <br>, <strong>).
        2. Lowercase text while preserving special technical symbols (+, #, /, .).
        3. Replace irregular whitespace with single space.
        """
        if not text:
            return ""

        # Step 1: Strip HTML tags
        cleaned = re.sub(r"<[^>]+>", " ", text)

        # Step 2: Unescape common HTML entities
        cleaned = (
            cleaned.replace("&amp;", "&")
                   .replace("&nbsp;", " ")
                   .replace("&lt;", "<")
                   .replace("&gt;", ">")
                   .replace("&quot;", '"')
        )

        # Step 3: Lowercase
        lowered = cleaned.lower()

        # Step 4: Normalize whitespace while retaining punctuation needed for tokens
        # like c++, .net, ci/cd, a/b testing
        normalized = re.sub(r"[\r\n\t]+", " ", lowered)
        normalized = re.sub(r"\s+", " ", normalized).strip()

        return normalized

    def extract_skills(self, text: str) -> List[str]:
        """
        Extract matching canonical skills from job text without false substrings.
        Returns a sorted, deduplicated list of canonical skill names.
        """
        if not text:
            return []

        normalized_text = self.normalize_text(text)
        matched_skills: Set[str] = set()

        for rule in self.compiled_rules:
            pattern: re.Pattern = rule["pattern"]
            canonical: str = rule["canonical"]

            if pattern.search(normalized_text):
                matched_skills.add(canonical)

        return sorted(list(matched_skills))


# Module-level singleton helper for PySpark UDF or direct script usage
_EXTRACTOR_INSTANCE = None


def get_skill_extractor(dict_path: str = None) -> NLPSkillExtractor:
    global _EXTRACTOR_INSTANCE
    if _EXTRACTOR_INSTANCE is None:
        if dict_path is None:
            from config.settings import SKILL_DICTIONARY_PATH
            dict_path = SKILL_DICTIONARY_PATH
        _EXTRACTOR_INSTANCE = NLPSkillExtractor(dict_path)
    return _EXTRACTOR_INSTANCE


def extract_skills_standalone(text: str) -> List[str]:
    """Helper function suited for standalone execution and PySpark UDF wrapping."""
    extractor = get_skill_extractor()
    return extractor.extract_skills(text)


if __name__ == "__main__":
    test_sample = """
    <p>Looking for a <strong>Senior Data Scientist / Data Engineer</strong> with 5+ years of experience in
    Python, SQL, Scala, Java, and C++ or .NET.</p>
    <p>Must have deep expertise in PySpark, Apache Spark, Apache Flink, Apache Iceberg, and Hadoop ecosystem.</p>
    <div>Hands-on skills with PyTorch, Scikit-Learn, TF-IDF, MLflow, and fine-tuning LLM / RAG architectures with LangChain & Vector Databases.</div>
    <div>Experience building ETL/ELT data pipelines with Airflow, dbt, CI/CD, Docker, Kubernetes, and Terraform on AWS.</div>
    <div>Datastores: PostgreSQL, MongoDB, and Redis (NoSQL).</div>
    <div>Nice to have: R programming and Tableau or Power BI dashboards. Note: JavaScript and R&D admin excluded.</div>
    """
    ext = get_skill_extractor()
    skills = ext.extract_skills(test_sample)
    print("Extracted Skills from Test Sample:")
    for s in skills:
        print(f" - {s}")
