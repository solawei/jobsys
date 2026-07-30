import unittest

import jobsys.handlers  # triggers registration of all handlers
from jobsys.registry import JOB_HANDLERS, get_handler


class TestRegistry(unittest.TestCase):
    def test_handlers_registered_on_import(self):
        self.assertIn("noop", JOB_HANDLERS)
        self.assertIn("add_numbers", JOB_HANDLERS)

    def test_get_handler_returns_callable(self):
        handler = get_handler("add_numbers")
        result = handler({"a": 2, "b": 3})
        self.assertEqual(result, {"sum": 5})

    def test_get_handler_unknown_type_raises_clear_error(self):
        with self.assertRaises(KeyError) as ctx:
            get_handler("does_not_exist")
        self.assertIn("does_not_exist", str(ctx.exception))

    def test_noop_handler_echoes_payload(self):
        handler = get_handler("noop")
        result = handler({"x": 1})
        self.assertEqual(result, {"echo": {"x": 1}})


if __name__ == "__main__":
    unittest.main()