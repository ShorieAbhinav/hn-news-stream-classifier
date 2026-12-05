"""Prevent regression of the Spark worker helper import problem."""
import unittest
from pyspark import cloudpickle

class TestWorkerImports(unittest.TestCase):
    def test_worker_module_importable(self):
        from src.ner_udf import named_entities
        self.assertEqual(named_entities(None), [])
        self.assertEqual(named_entities(''), [])
        self.assertEqual(cloudpickle.loads(cloudpickle.dumps(named_entities)), named_entities)

if __name__ == '__main__':
    unittest.main()
