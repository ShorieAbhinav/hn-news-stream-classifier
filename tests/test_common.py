"""Offline tests: no external API, Spark, or Kafka required."""
import unittest
from src.common import clean_html, entity_key, hn_item_to_message, human_label
from src.evaluate_manual import evaluate


class TestParsing(unittest.TestCase):
    def test_clean_html_and_entities(self):
        self.assertEqual(clean_html("<p>OpenAI &amp; Google</p><p>in Texas</p>"), "OpenAI & Google in Texas")

    def test_hn_comment(self):
        record = hn_item_to_message({"id": 12, "type": "comment", "text": "<p>Microsoft announced a new processor.</p>", "time": 1})
        self.assertEqual(record["message_id"], "12")
        self.assertEqual(record["text"], "Microsoft announced a new processor.")
        self.assertIn("item?id=12", record["source_url"])

    def test_hn_story(self):
        record = hn_item_to_message({"id": 11, "type": "story", "title": "NASA publishes new research results"})
        self.assertEqual(record["text"], "NASA publishes new research results")

    def test_deleted_skipped(self):
        self.assertIsNone(hn_item_to_message({"id": 100, "type": "comment", "deleted": True, "text": "Really important long comment"}))
        self.assertIsNone(hn_item_to_message({"id": 101, "type": "poll", "text": "Really important long text"}))
        self.assertIsNone(hn_item_to_message({"id": 102, "type": "comment", "text": "too short"}))

    def test_entity_key(self):
        self.assertEqual(entity_key("  New   York ", "GPE"), "GPE|new york")

    def test_human_labels(self):
        self.assertEqual(human_label(" sci/tech "), "Sci/Tech")
        self.assertEqual(human_label("none"), "None of these")
        with self.assertRaises(ValueError):
            human_label("")

    def test_manual_metrics_with_50_labels(self):
        rows = ([{"human_label": "Sci/Tech", "predicted_class": "Sci/Tech"} for _ in range(40)]
                + [{"human_label": "World", "predicted_class": "Sports"} for _ in range(5)]
                + [{"human_label": "None of these", "predicted_class": "Business"} for _ in range(5)])
        metrics, errors = evaluate(rows)
        self.assertEqual(metrics["fit_one_of_four"], 45)
        self.assertEqual(metrics["none_of_these"], 5)
        self.assertEqual(metrics["accuracy_on_applicable_messages"], 40 / 45)
        self.assertEqual(len(errors), 5)

    def test_manual_missing_labels_rejected(self):
        with self.assertRaises(ValueError):
            evaluate([{"human_label": "", "predicted_class": "World"} for _ in range(50)])


if __name__ == "__main__":
    unittest.main()
