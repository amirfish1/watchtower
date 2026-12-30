import unittest

from watchtower import workers


class MinorBlockContractTest(unittest.TestCase):
    def test_contract_names_gate_flags(self):
        c = workers.MINOR_BLOCK_CONTRACT
        for flag in ("--class code-change-revertable", "--weight minor",
                     "--undo", "--attest", "--commit"):
            self.assertIn(flag, c)

    def test_evidence_and_authority_in_both_goals(self):
        for goal in (workers.DRAIN_GOAL_TEMPLATE, workers.RUN_ONCE_GOAL_TEMPLATE):
            self.assertNotIn("Missing information, consequential", goal)
            self.assertIn("finish all authorized checks before escalating", goal)
            self.assertIn("compare source usage with current records", goal)
            self.assertIn("within existing authority", goal)
            self.assertIn("Trace inherited approval requirements", goal)
            self.assertIn("without answering for the owner", goal)
            self.assertIn("cite the source and scope", goal)
            self.assertIn("An explicit hold stays in force", goal)

    def test_contract_in_both_worker_prompts(self):
        src = open(workers.__file__).read()
        self.assertEqual(src.count("+ MINOR_BLOCK_CONTRACT +"), 2)


if __name__ == "__main__":
    unittest.main()
