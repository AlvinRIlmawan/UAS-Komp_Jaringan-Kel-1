import tempfile
import unittest
from pathlib import Path

from database import get_batch_status, get_stats, register_batch, save_records, update_batch_status
from providers import demo_records
from transform import classify_category, transform_records


class TestTransform(unittest.TestCase):
    def test_category_classification(self):
        self.assertEqual(classify_category("Gempa bumi di Pacitan"), "earthquake")
        self.assertEqual(classify_category("Banjir melanda Semarang"), "flood")
        self.assertEqual(classify_category("Longsor di Garut"), "landslide")

    def test_demo_transform_preserves_records(self):
        processed = transform_records(demo_records())
        self.assertEqual(len(processed), 4)
        self.assertIn("keywords", processed[0])
        self.assertIn("category", processed[0])


class TestLoadAndGrouping(unittest.TestCase):
    def test_demo_grouping_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "test.db")
            transformed = transform_records(demo_records())
            first = save_records(transformed, "batch-1", db_path)
            self.assertEqual(first["inserted"], 4)
            self.assertEqual(first["new_groups"], 2)
            self.assertEqual(first["matched_to_existing_group"], 2)

            second = save_records(transformed, "batch-2", db_path)
            self.assertEqual(second["inserted"], 0)
            self.assertEqual(second["duplicates_skipped"], 4)

            register_batch("batch-1", "demo", 4, "EXTRACTED", db_path)
            update_batch_status("batch-1", "LOADED", transformed_count=4,
                                load_summary={"inserted": 4}, db_path=db_path)
            batch = get_batch_status("batch-1", db_path)
            self.assertEqual(batch["status"], "LOADED")
            self.assertEqual(batch["load_summary"]["inserted"], 4)

            stats = get_stats(db_path)
            self.assertEqual(stats["total_records"], 4)
            self.assertEqual(stats["total_event_groups"], 2)
            self.assertEqual(stats["recent_batches"][0]["status"], "LOADED")


if __name__ == "__main__":
    unittest.main()
