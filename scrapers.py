"""
scraper.py
Apache Jira Web Scraper for Multiple Projects (Optimized)
---------------------------------------------------------
Scrapes issues and comments from 3 Apache Jira projects:
  1. HADOOP
  2. SPARK
  3. KAFKA

Transforms data into clean JSONL format and handles pagination,
retries, rate-limits, and checkpoints automatically.

No API key or authentication required.
"""

import requests
import json
import time
import os
import logging
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from bs4 import BeautifulSoup
from typing import Dict, Any

# ---------- CONFIG ----------
JIRA_BASE = "https://issues.apache.org/jira/rest/api/2/search"
PROJECTS = ["HADOOP", "SPARK", "KAFKA"]     # 3 projects for your assignment

# 🚀 Optimized for faster results (safe for demonstration)
MAX_RESULTS = 200        # Fetch 200 issues per request instead of 50
LIMIT_ISSUES = 1000      # Stop after 1000 issues per project (for assignment)
POLITE_PAUSE = 0.5       # Small delay between requests
REQUEST_TIMEOUT = 30
LOG_LEVEL = logging.INFO
CHECKPOINT_FILE = "checkpoint.json"
OUTPUT_DIR = "outputs"
# ----------------------------

logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s - %(levelname)s - %(message)s")
HEADERS = {"Accept": "application/json", "User-Agent": "apache-jira-scraper/1.0 (meetpatel)"}


# ---------- Utility Functions ----------
def load_checkpoint() -> Dict[str, Any]:
    """Load saved progress (checkpoint file)."""
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}

def save_checkpoint(cp: Dict[str, Any]) -> None:
    """Save progress to checkpoint file."""
    with open(CHECKPOINT_FILE, "w", encoding="utf-8") as f:
        json.dump(cp, f, indent=2)

def html_to_text(html: str) -> str:
    """Convert HTML content to clean plain text."""
    if html is None:
        return ""
    try:
        soup = BeautifulSoup(html, "html.parser")
        text = soup.get_text(separator="\n")
        lines = [line.strip() for line in text.splitlines()]
        return "\n".join([ln for ln in lines if ln])
    except Exception:
        return html

@retry(wait=wait_exponential(multiplier=1, min=2, max=60),
       stop=stop_after_attempt(6),
       retry=retry_if_exception_type(Exception))
def fetch_page(jql: str, start_at: int) -> Dict[str, Any]:
    """Fetch a single page of issues from Jira REST API."""
    params = {
        "jql": jql,
        "startAt": start_at,
        "maxResults": MAX_RESULTS,
        "expand": "renderedFields,comment"
    }
    resp = requests.get(JIRA_BASE, params=params, headers=HEADERS, timeout=REQUEST_TIMEOUT)
    if resp.status_code >= 500 or resp.status_code == 429:
        resp.raise_for_status()
    resp.raise_for_status()
    return resp.json()

def classify_issue_by_keywords(title: str, description: str) -> str:
    """Classify issue type by keywords."""
    text = (title + " " + description).lower()
    if any(k in text for k in ["error", "fail", "bug", "crash", "exception", "nullpointer"]):
        return "bug"
    if any(k in text for k in ["feature", "enhancement", "request", "improvement"]):
        return "feature"
    if any(k in text for k in ["doc", "documentation", "readme"]):
        return "docs"
    return "other"

def transform_issue(issue_raw: Dict[str, Any]) -> Dict[str, Any]:
    """Convert raw Jira issue JSON into clean structured format."""
    fields = issue_raw.get("fields", {})
    issue_key = issue_raw.get("key")
    out = {
        "id": issue_key,
        "project": (fields.get("project") or {}).get("key"),
        "title": fields.get("summary"),
        "status": (fields.get("status") or {}).get("name"),
        "priority": (fields.get("priority") or {}).get("name"),
        "reporter": (fields.get("reporter") or {}).get("displayName"),
        "assignee": (fields.get("assignee") or {}).get("displayName") if fields.get("assignee") else None,
        "labels": fields.get("labels") or [],
        "created_at": fields.get("created"),
        "updated_at": fields.get("updated"),
    }

    # Description
    desc = issue_raw.get("renderedFields", {}).get("description") or fields.get("description")
    out["description"] = html_to_text(desc)

    # Comments
    comments = []
    comment_container = fields.get("comment") or {}
    for c in comment_container.get("comments", []):
        comments.append({
            "author": (c.get("author") or {}).get("displayName"),
            "created": c.get("created"),
            "body": html_to_text(c.get("body"))
        })
    out["comments"] = comments

    # Derived summary & classification
    desc_text = out["description"] or ""
    sentences = desc_text.split(".")
    if len(sentences) >= 2:
        summary = (sentences[0].strip() + ". " + sentences[1].strip())[:300]
    else:
        summary = desc_text[:300]
    out["derived"] = {
        "summary": summary,
        "classification": classify_issue_by_keywords(out["title"] or "", out["description"] or "")
    }
    return out

def write_jsonl_line(obj: Dict[str, Any], path: str):
    """Write a single JSON object as a line in JSONL file."""
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")

# ---------- Main scraping logic ----------
def scrape_project(project_key: str):
    """Scrape one project and save its issues as JSONL."""
    cp = load_checkpoint()
    start_at = cp.get(project_key, 0)
    jql = f"project={project_key} ORDER BY created ASC"

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    output_file = os.path.join(OUTPUT_DIR, f"{project_key.lower()}.jsonl")

    if not os.path.exists(output_file):
        open(output_file, "w", encoding="utf-8").close()

    while True:
        data = fetch_page(jql, start_at)
        issues = data.get("issues", [])
        total = data.get("total", 0)
        if not issues:
            logging.info(f"[{project_key}] No more issues. Done.")
            break

        for iss in issues:
            transformed = transform_issue(iss)
            write_jsonl_line(transformed, output_file)

        start_at += len(issues)
        cp[project_key] = start_at
        save_checkpoint(cp)
        logging.info(f"[{project_key}] Processed {start_at}/{total} issues.")

        # ✅ Stop if limit reached or all issues done
        if start_at >= total or start_at >= LIMIT_ISSUES:
            logging.info(f"[{project_key}] Reached limit ({LIMIT_ISSUES}). Stopping early for demo.")
            break

        time.sleep(POLITE_PAUSE)

    logging.info(f"[{project_key}] ✅ Finished scraping. Output: {output_file}")

# ---------- Entry Point ----------
if __name__ == "__main__":
    logging.info("Starting Apache Jira Scraper for 3 Projects (Optimized)...")
    for project in PROJECTS:
        try:
            scrape_project(project)
        except Exception as e:
            logging.exception(f"Error scraping project {project}")
    logging.info("All projects completed successfully.")
