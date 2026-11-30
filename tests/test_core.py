import json, os, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from adfkit import core

EX = os.path.join(os.path.dirname(__file__), "..", "examples")


class T(unittest.TestCase):
    def test_generate_lint_ok(self):
        p = core.generate(core.load(f"{EX}/spec.json"))
        self.assertEqual(len(p["properties"]["activities"]), 3)
        self.assertEqual(core.lint(p), [])
        self.assertEqual(len(core.layers(p)), 1)

    def test_sequential_layers(self):
        s = core.load(f"{EX}/spec.json"); s["sequential"] = True
        self.assertEqual(len(core.layers(core.generate(s))), 3)

    def test_lint_bad(self):
        msgs = [m for _, m in core.lint(core.load(f"{EX}/malo.json"))]
        self.assertTrue(any("ciclo" in m for m in msgs))
        self.assertTrue(any("'Z'" in m for m in msgs))


if __name__ == "__main__":
    unittest.main()
