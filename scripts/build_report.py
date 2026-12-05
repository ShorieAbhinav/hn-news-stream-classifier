"""Create an honest, polished CS4371 project report PDF, updating live values if available.

Run as: python scripts/build_report.py --root . --output report.pdf [...]
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, PageBreak, Table, TableStyle,
    Image, KeepTogether, HRFlowable,
)

DARK = colors.HexColor("#10263B")
TEAL = colors.HexColor("#047C88")
MID = colors.HexColor("#385B6B")
PALE = colors.HexColor("#ECF6F7")
GREY = colors.HexColor("#5C6B77")
PAPER = colors.HexColor("#FBFCFD")


def read_csv(filepath: Path) -> list[dict]:
    if not filepath.exists():
        return []
    with filepath.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def read_json(filepath: Path) -> dict:
    if not filepath.exists():
        return {}
    try:
        return json.loads(filepath.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return {}


def maybe_file(filepath: Path) -> str:
    return "AVAILABLE" if filepath.exists() else "NOT YET MEASURED"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=".")
    parser.add_argument("--output", required=True)
    parser.add_argument("--team-number", default="53")
    parser.add_argument("--netid", default="[NETID]")
    parser.add_argument("--partner-name", default="[PARTNER NAME NEEDED]")
    parser.add_argument("--partner-netid", default="[PARTNER NETID NEEDED]")
    parser.add_argument("--partner-contribution", default="Partner to confirm work completed before submission.")
    parser.add_argument("--video-link", default="[NARRATED VIDEO LINK NEEDED]")
    args = parser.parse_args()
    root = Path(args.root).resolve()
    output = Path(args.output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    data_path = root / "outputs"

    raw_summary = (data_path / "batch/collection_summary.txt")
    summary_text = raw_summary.read_text(encoding="utf-8") if raw_summary.exists() else ""
    class_counts = read_csv(data_path / "agnews_class_counts.csv")
    predicted_counts = read_csv(data_path / "batch/predicted_class_counts.csv")
    metrics = read_json(data_path / "batch/manual_accuracy.json")
    observed = read_json(data_path / "run_verification.json")
    capture_rows = read_csv(data_path / "figures/kibana_captures.csv")
    stream_rows = read_csv(data_path / "stream_class_counts.csv")
    mistakes = read_csv(data_path / "batch/manual_mistakes.csv")
    transcript_names = sorted(p.stem.replace("_", " ") for p in (root / "ai_transcripts").glob("*.pdf"))
    train_meta = read_json(data_path / "training_metadata.json")
    predictions = read_csv(data_path / "batch/predictions.csv")
    examples = read_csv(data_path / "batch/five_examples_per_class.csv")
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="CoverTitleX", fontName="Helvetica-Bold", fontSize=25, leading=31,
                              textColor=DARK, spaceAfter=16))
    styles.add(ParagraphStyle(name="CoverSubtitleX", fontName="Helvetica", fontSize=12, leading=17,
                              textColor=MID, spaceAfter=8))
    styles.add(ParagraphStyle(name="SectionX", fontName="Helvetica-Bold", fontSize=14, leading=18,
                              textColor=TEAL, spaceBefore=16, spaceAfter=8, keepWithNext=True))
    styles.add(ParagraphStyle(name="SubsectionX", fontName="Helvetica-Bold", fontSize=10.5, leading=14,
                              textColor=DARK, spaceBefore=10, spaceAfter=5, keepWithNext=True))
    styles.add(ParagraphStyle(name="BodyX", fontName="Helvetica", fontSize=9.6, leading=14.2,
                              textColor=DARK, spaceAfter=8))
    styles.add(ParagraphStyle(name="SmallX", fontName="Helvetica", fontSize=8.4, leading=12,
                              textColor=MID, spaceAfter=5))
    styles.add(ParagraphStyle(name="TableX", fontName="Helvetica", fontSize=8.5, leading=11,
                              textColor=DARK))
    styles.add(ParagraphStyle(name="TableHeaderX", fontName="Helvetica-Bold", fontSize=8.5, leading=12,
                              textColor=colors.white))
    styles.add(ParagraphStyle(name="WarningX", fontName="Helvetica-Bold", fontSize=9.0, leading=13,
                              textColor=colors.HexColor("#945A00"), spaceAfter=10))

    def P(content: str, style="BodyX"):
        return Paragraph(content, styles[style])

    def H(heading: str):
        return P(escape(heading), "SectionX")

    def S(heading: str):
        return P(escape(heading), "SubsectionX")

    def para(text: str):
        return P(escape(text))

    def T(headers: list[str], rows: list[list[str]], widths=None):
        data = [[P(escape(str(x)), "TableHeaderX") for x in headers]]
        for row in rows:
            data.append([P(escape(str(x)), "TableX") for x in row])
        table = Table(data, colWidths=widths, hAlign="LEFT", repeatRows=1)
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), DARK),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, PALE]),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("LEFTPADDING", (0, 0), (-1, -1), 8),
            ("RIGHTPADDING", (0, 0), (-1, -1), 8),
            ("TOPPADDING", (0, 0), (-1, -1), 6),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("LINEBELOW", (0, 0), (-1, 0), 1, TEAL),
        ]))
        return table

    story = []
    story.append(Spacer(1, 0.25 * inch))
    story.append(P("CS4371 | GROUP PROJECT 1", "CoverSubtitleX"))
    story.append(P("Spark Streaming with Kafka<br/>&amp; Text Classification with Spark MLlib", "CoverTitleX"))
    story.append(HRFlowable(width="100%", thickness=2, color=TEAL, spaceBefore=5, spaceAfter=18))
    story.append(T(["Submission detail", "Provided / required value"], [
        ["Team member", "Sarah Parratt"],
        ["Team number", args.team_number],
        ["NetID", args.netid],
        ["Additional team member", args.partner_name + " / " + args.partner_netid],
        ["Semester", "Fall 2026"],
        ["Narrated demo link (<= 8 min)", args.video_link],
    ], widths=[1.9*inch, 4.75*inch]))
    story.append(Spacer(1, 0.18*inch))
    pending = []
    if not metrics:
        pending.append("50 personal labels and resulting evaluation")
    if args.partner_name.startswith("[") or args.partner_netid.startswith("["):
        pending.append("partner name, NetID and confirmed contributions")
    if args.team_number.startswith("["):
        pending.append("assigned team number")
    if args.video_link.startswith("["):
        pending.append("student narration and viewable demo link")
    if pending:
        story.append(P("Pending for submission: " + escape(", ".join(pending)) + ".", "WarningX"))
    story.append(H("Contributions"))
    story.append(T(["Contributor", "Work performed"], [
        ["Sarah Parratt", "Set up and ran the original Windows/WSL stack and 1,500-message collection. Created and supplied the original Kibana evidence. Personal labeling and narrated demonstration are student responsibilities."],
        [args.partner_name, args.partner_contribution],
        ["OpenAI ChatGPT and Codex in ChatGPT Work", "Assisted with implementation, testing, diagrams and drafting. On the student's computer, verified the stack, ran MLlib training and classification, gathered further live evidence and assembled the package."],
    ], widths=[2.0*inch, 4.65*inch]))
    story.append(Spacer(1, 0.10*inch))
    story.append(P("The handout calls for teams of three or four. Confirm the complete roster, any exception to the team-size rule, and the late-submission route with course staff. Each member must confirm their contribution and narrate their part of the demonstration.", "SmallX"))
    story.append(PageBreak())
    story.append(H("Project overview"))
    story.append(para("The implementation collects real public Hacker News text with a polling producer, sends messages to Kafka topic1, and uses Apache Spark Structured Streaming to recognize named entities and maintain cumulative mention counts. Kafka topic2 carries count snapshots to Logstash and Elasticsearch for a top-ten entity visualization in Kibana. A separate Spark MLlib pipeline trains on AG News and classifies the same collected messages in both batch and real-time modes."))
    diagram = data_path / "figures/system_architecture.png"
    if diagram.exists():
        story.append(H("System architecture and processing flow"))
        story.append(para("The diagram shows the two consumers of Kafka topic1 and the shared PipelineModel used for batch and live classification."))
        story.append(Image(str(diagram), width=6.80 * inch, height=3.83 * inch, kind="proportional"))
        story.append(S("Relationship between the two project parts"))
        story.append(para("Part 1 collects public Hacker News records into Kafka topic1, performs named-entity recognition with Structured Streaming, and publishes cumulative entity counts to topic2. Part 2 reads the original messages from topic1 and uses the saved AG News PipelineModel for batch and live topic classification."))
        story.append(PageBreak())

    story.append(H("Part 1 - Real-time collection, entity counts and visualization"))
    story.append(S("Data source and preprocessing"))
    story.append(para("The Hacker News public Firebase API exposes new public story and comment items without a secret API key. The producer inspects increasing item IDs from the maxitem endpoint; it extracts the title/body from stories and the content from comments, removes HTML formatting and whitespace, ignores deleted/dead and very short items, and writes each accepted record to topic1 and an archived JSONL file. An optional first-run backfill of recent genuine items accelerates a class demonstration; it must not be described as newly created live data."))
    story.append(S("Structured Streaming architecture"))
    story.append(T(["Stage", "Implementation"], [
        ["Input", "HN API -> Kafka topic1 (JSON message_id, text, source metadata)"],
        ["Entity extraction", "Spark readStream -> spaCy en_core_web_sm NER -> explode PERSON/ORG/GPE/etc. mentions"],
        ["Running total", "Normalize name case/whitespace; group by entity text and entity type; cumulative count"],
        ["Output", "Spark complete-mode microbatch snapshot -> Kafka topic2; JSON count/batch/update time"],
        ["Visualization", "Logstash consumes topic2 -> Elasticsearch upsert by entity_key -> Kibana top-10 bar chart"],
    ], widths=[1.40*inch, 5.25*inch]))
    story.append(S("Count meaning"))
    story.append(para("For each distinct (normalized entity text, entity type) pair, the cumulative count is the number of extracted entity mentions processed by the stream so far. An entity can be mentioned multiple times in one text item. Every new output snapshot overwrites the document with the same stable entity_key in Elasticsearch, preventing the bar chart from double-counting repeated published snapshots."))
    story.append(S("Observed entity counts"))
    if capture_rows:
        first, last = capture_rows[0], capture_rows[-1]
        story.append(para(f"The original archive contains {int(first['topic1_end_offset']):,} real Hacker News records. The continuation sent {int(last['topic1_end_offset'])-int(first['topic1_end_offset']):,} additional, previously unprocessed items to the same Kafka topic. The continuation used a separate archive and cursor. The running NER job used its existing checkpoint."))
        story.append(para(f"Indexed entity records grew from {int(first['elasticsearch_documents']):,} to {int(last['elasticsearch_documents']):,}. The bar for ai grew from {first['ai']} to {last['ai']}, consistent with a technical discussion feed. The classifier and named-entity recognizer operate independently. The spaCy model can assign an unexpected type to technical words or split related name variants."))
        story.append(T(["Capture (Chicago time)", "Elapsed", "Topic1 end offset", "Entity records", "ai"], [
            [row["captured_local"], row["elapsed"], row["topic1_end_offset"], row["elasticsearch_documents"], row["ai"]]
            for row in capture_rows
        ], widths=[2.30*inch, 0.85*inch, 1.25*inch, 1.35*inch, 0.90*inch]))
        story.append(P("Kibana ranks entity.keyword by Max(count). Each row pairs the screenshot time with an Elasticsearch aggregation and Kafka offsets from that observation. A document represents an entity and type. Topic2 emits updated cumulative snapshots.", "SmallX"))
    diagram = data_path / "figures/part1_pipeline_diagram.png"
    if diagram.exists():
        story.append(PageBreak())
        story.append(H("Part 1 pipeline"))
        story.append(Image(str(diagram), width=6.65*inch, height=4.25*inch, kind="proportional"))
        old_figure = data_path / "figures/kibana_top10_actual_2026-11-17_0803.png"
        if old_figure.exists():
            story.append(S("Original Kibana chart supplied by Sarah"))
            story.append(Image(str(old_figure), width=6.50*inch, height=3.40*inch, kind="proportional"))
            story.append(P("November 17, 2026, 08:03 local time, as recorded in the original screenshot filename.", "SmallX"))
    if capture_rows:
        for i, row in enumerate(capture_rows):
            if i % 2 == 0:
                story.append(PageBreak())
                story.append(H("Part 1 | Live Kibana captures"))
            shot = data_path / "figures" / row["screenshot"]
            story.append(KeepTogether([
                P(f"<b>Capture {i+1}</b> &nbsp; {escape(row['captured_local'])} &nbsp; | &nbsp; Elapsed {escape(row['elapsed'])} &nbsp; | &nbsp; Topic1 offset {int(row['topic1_end_offset']):,}", "SmallX"),
                Image(str(shot), width=6.55*inch, height=4.19*inch, kind="proportional"),
                Spacer(1, 0.10*inch),
            ]))
    story.append(PageBreak())

    story.append(H("Part 2 - Topic classification with Spark MLlib"))
    story.append(S("2.1 Training data and collected messages"))
    story.append(para("The model is trained on the AG News training split: 120,000 text-label examples in four classes (0 World, 1 Sports, 2 Business, 3 Sci/Tech). The training script reads the Parquet file into a Spark DataFrame, records the class counts and validates that the complete 120,000-row split is present. The classification input is exactly the text collected in Part 1, read either from a batch Kafka snapshot or the producer's JSONL archive; missing and duplicate text are excluded."))
    if class_counts:
        story.append(T(["AG News label", "Observed training rows"], [[r.get("class", "?"), r.get("article_count", "?")] for r in class_counts], widths=[3.0*inch, 3.65*inch]))
    else:
        story.append(P("<b>AG News class counts: NOT MEASURED HERE.</b> The code outputs actual per-class counts to outputs/agnews_class_counts.csv after downloading the dataset and running training.", "WarningX"))
    if summary_text:
        story.append(P("<b>Collection summary:</b> " + escape(". ".join(x.strip() for x in summary_text.splitlines()) + "."), "SmallX"))
    elif observed:
        story.append(P("<b>Initial collection verified:</b> 1,500 published/saved real messages. The exact count remaining after removal of empty/duplicate texts has not yet been computed by batch_classify.py and must not be assumed to equal 1,500.", "WarningX"))
    else:
        story.append(P("<b>Collection summary: NOT YET MEASURED.</b> At least 1,000 nonempty, distinct streamed messages are required before inference.", "WarningX"))
    story.append(S("2.2 Fitted PipelineModel and configuration"))
    story.append(T(["Stage", "Settings / purpose"], [
        ["RegexTokenizer", "Lowercase, non-word delimiters, minimum token length 2"],
        ["StopWordsRemover", "Exclude high-frequency function words"],
        ["HashingTF", str(train_meta.get("num_features", 65536)) + " hashing bins" + (" (observed run settings)" if train_meta else " (code default; not yet trained here)")],
        ["IDF", "Inverse document frequency, minimum document frequency 2"],
        ["LogisticRegression", "Multinomial (4 classes), " + str(train_meta.get("max_iter", 40)) + " maximum iterations, regParam=0.08" + (" (observed run settings)" if train_meta else " (code default)")],
        ["PipelineModel", "Persist all fitted transformations and classification coefficients; reload for batch and live inference"],
    ], widths=[1.70*inch, 4.95*inch]))
    diagram = data_path / "figures/part2_pipeline_diagram.png"
    if diagram.exists():
        story.append(PageBreak())
        story.append(H("Part 2 pipeline"))
        story.append(Image(str(diagram), width=6.65*inch, height=3.56*inch, kind="proportional"))
    story.append(S("2.3(a) Batch classification and class distribution"))
    if predicted_counts:
        story.append(T(["Predicted class", "Observed number of messages"],
                       [[r.get("class", "?"), r.get("messages", "?")] for r in predicted_counts], widths=[3.0*inch, 3.65*inch]))
        story.append(P(f"A total of <b>{len(predictions)}</b> prediction rows were exported with probability for the selected predicted class.", "SmallX"))
    else:
        story.append(P("<b>NOT YET MEASURED:</b> Prediction counts, all-message probabilities and the required five examples per class will be populated by running batch_classify.py over the actual collected stream.", "WarningX"))
    if examples:
        story.append(P(f"The archive includes {len(examples)} examples, five from each predicted class, in outputs/batch/five_examples_per_class.csv.", "SmallX"))
        story.append(PageBreak())
        story.append(H("Batch examples and model probabilities"))
        story.append(P("Text excerpts are shortened for the report. The accompanying CSV contains the complete messages and exported probabilities.", "SmallX"))
        from textwrap import shorten
        story.append(T(["Predicted class", "Hacker News text excerpt", "Probability"], [
            [row["predicted_class"], shorten(" ".join(row["text"].split()), width=95, placeholder="..."), f"{float(row['predicted_probability']):.3f}"]
            for row in examples
        ], widths=[1.13*inch, 4.62*inch, 0.90*inch]))
    story.append(PageBreak())
    story.append(S("2.3(b) Manual inspection of 50 random messages"))
    if metrics:
        valid = metrics.get("fit_one_of_four", "?")
        none = metrics.get("none_of_these", "?")
        good = metrics.get("correct_of_four", "?")
        score = metrics.get("accuracy_on_applicable_messages")
        score_str = f"{100*score:.1f}%" if isinstance(score, (float, int)) else "undefined (no in-scope samples)"
        story.append(T(["Metric", "Calculated result"], [
            ["Random human-labeled messages", str(metrics.get("total_hand_labeled", "?"))],
            ["Applicable to four classes", str(valid)],
            ["Labeled None of these", str(none)],
            ["Correct among four classes", str(good)],
            ["Accuracy (correct/applicable)", score_str],
        ], widths=[3.6*inch, 3.05*inch]))
    else:
        story.append(P("<b>Personal evaluation pending.</b> A team member must read all 50 random messages and assign World, Sports, Business, Sci/Tech or None of these. Record who assigned the labels in the contribution table. The evaluator calculates accuracy on applicable messages and counts out-of-scope messages separately.", "WarningX"))
    story.append(S("2.3(c) Real-time class-count query"))
    story.append(para("A second Structured Streaming query reads topic1 with its own checkpoint, applies the same saved PipelineModel and prints running class counts in complete mode. The demo used a 15-second trigger. The initial microbatch read the original retained Kafka records. Subsequent microbatches counted the continuation records as the producer published them. Batch inference deduplicates text and the live query counts Kafka records."))
    if stream_rows:
        cols = ["batch", "World", "Sports", "Business", "Sci/Tech", "total"]
        story.append(T(["Spark batch", "World", "Sports", "Business", "Sci/Tech", "Total"], [
            [row[col] for col in cols] for row in stream_rows
        ], widths=[1.12*inch, 1.05*inch, 1.05*inch, 1.11*inch, 1.17*inch, 1.15*inch]))
        story.append(P("Source: outputs/live_classes.log and outputs/stream_class_counts.csv.", "SmallX"))

    story.append(H("Discussion and limitations"))
    if predicted_counts:
        counts = {r["class"]: int(r["messages"]) for r in predicted_counts}
        share = counts["Sci/Tech"] / len(predictions)
        story.append(para(f"Sci/Tech accounted for {counts['Sci/Tech']:,} of {len(predictions):,} cleaned messages ({share:.1%}). That concentration is plausible for Hacker News. It measures model assignments and alone says little about which individual labels are correct."))
    story.append(para("AG News contains edited articles. Hacker News includes headlines, comments, questions and code. Domain-specific terms can help on clearly topical stories. Short replies, vague references, jokes and out-of-domain messages can still receive a high-scoring forced prediction."))
    if mistakes:
        from textwrap import shorten
        story.append(T(["Human label", "Predicted", "Example excerpt"], [
            [r["human_label"], r["predicted_class"], shorten(" ".join(r["text"].split()), width=125, placeholder="...")]
            for r in mistakes[:5]
        ], widths=[1.20*inch, 1.10*inch, 4.35*inch]))
        story.append(P("Full disagreements and model probabilities appear in outputs/batch/manual_mistakes.csv.", "SmallX"))
    elif metrics:
        story.append(para("The labeled sample contained no in-scope disagreements."))
    else:
        story.append(para("The 50 independent student labels are pending. Out-of-scope counts, manual accuracy and verified error examples depend on those labels."))
    story.append(S("Engineering constraints and reproducibility"))
    story.append(para("The producer saves its cursor and local JSONL archive, which permits restarting and a reproducible batch read. Paths to files, model, checkpoints and report are CLI arguments rather than hardcoded personal folders. A fresh demo needs empty checkpoints and topics if counts must be reset. Streaming aggregation stores cumulative state and is suited to this short course exercise, not indefinite retention. The local Docker demo intentionally disables security and must not be published on a network. Network interruptions and Kafka retry semantics can produce repeated events in failure scenarios."))
    story.append(PageBreak())
    story.append(H("Evidence inventory"))
    story.append(T(["Evidence", "Archive path or status"], [
        ["Hacker News data", "outputs/hn_messages.jsonl and outputs/hn_continuation.jsonl"],
        ["Kibana interval captures and measurements", "outputs/figures/ and outputs/figures/kibana_captures.csv"],
        ["AG News class counts and model", "outputs/agnews_class_counts.csv and outputs/agnews_pipeline_model/"],
        ["Batch predictions, probabilities and samples", "outputs/batch/"],
        ["Live class counts and Spark console", "outputs/stream_class_counts.csv and outputs/live_classes.log"],
        ["50 personal labels and accuracy", "Calculated from the team's completed worksheet" if metrics else "Personal labels pending"],
    ], widths=[3.03*inch, 3.62*inch]))
    story.append(H("Appendix A | AI assistance"))
    story.append(T(["Tool used by Sarah Parratt", "Use disclosed"], [
        ["OpenAI ChatGPT", "Project guidance and assistance with source code, configuration, tests, diagrams and earlier report drafting."],
        ["OpenAI Codex in ChatGPT Work", "Inspected and operated the local environment, ran tests and model training, captured live evidence, exported results and prepared this report and archive."],
    ], widths=[2.40*inch, 4.25*inch]))
    if transcript_names:
        story.append(para("Transcript PDFs in ai_transcripts include " + ", ".join(transcript_names) + ". The ongoing Work chat export covers messages available at packaging. Each member should add any other AI chats they used for the project."))
    else:
        story.append(para("Add PDF exports of the AI chats used for this project to ai_transcripts."))
    story.append(H("References"))
    for line in [
        "Course handout: CS4371 Fall 2026, Group Project 1.",
        "Hacker News Firebase API: https://github.com/HackerNews/API",
        "AG News: https://huggingface.co/datasets/fancyzhx/ag_news",
        "Apache Spark: https://spark.apache.org/docs/4.0.1/",
        "spaCy: https://spacy.io/usage",
        "Elastic Stack: https://www.elastic.co/docs",
    ]:
        story.append(P(escape(line), "SmallX"))

    def page_number(canvas, doc):
        canvas.saveState()
        w, h = doc.pagesize
        canvas.setFillColor(DARK)
        canvas.rect(0, h - 0.13*inch, w, 0.13*inch, fill=1, stroke=0)
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(GREY)
        canvas.drawString(0.80*inch, 0.46*inch, f"CS4371  |  Team {args.team_number}  |  Fall 2026")
        canvas.drawRightString(w - 0.80*inch, 0.46*inch, f"Page {doc.page}")
        canvas.restoreState()

    doc = SimpleDocTemplate(str(output), pagesize=(8.5*inch, 11*inch),
                            rightMargin=0.80*inch, leftMargin=0.80*inch,
                            topMargin=0.68*inch, bottomMargin=0.75*inch,
                            title=f"CS4371 GP1 - Team {args.team_number}",
                            author=f"Team {args.team_number} (AI assistance disclosed)",
                            subject="Spark Streaming with Kafka and Spark MLlib - evidence-ready report draft")
    doc.build(story, onFirstPage=page_number, onLaterPages=page_number)
    print("Report PDF generated:", output)


if __name__ == "__main__":
    main()
