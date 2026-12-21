import unittest

from coordinator.lifecycle import result_line


class ResultLineTests(unittest.TestCase):
    def test_trailing_html_comment_markers_and_blank_lines_are_ignored(self):
        cases = (
            ('RESULT: done\n<!-- GOAL_COMPLETE -->', 'done'),
            ('Finished.\nRESULT: done\n\n<!-- GOAL_COMPLETE -->\n\n', 'done'),
            ('Finished.\nRESULT: done\n<!-- first -->\n<!-- GOAL_COMPLETE -->', 'done'),
            ('RESULT: blocked missing fixture\n<!-- GOAL_COMPLETE -->', 'blocked'),
            ('RESULT: partial tests left\n<!-- GOAL_COMPLETE -->\n', 'partial'),
            ('**RESULT: done**\n<!-- GOAL_COMPLETE -->', 'done'),
            ('`RESULT: blocked no access`\n<!-- GOAL_COMPLETE -->', 'blocked'),
            ('<!-- GOAL_COMPLETE -->\nRESULT: done', 'done'),
        )
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(result_line({'text': text}), expected)

    def test_prose_after_result_or_only_html_comment_returns_none(self):
        cases = (
            'RESULT: done\nExtra prose',
            'RESULT: done\nExtra prose\n<!-- GOAL_COMPLETE -->',
            'RESULT: done\n<!-- a --> Extra prose <!-- b -->',
            '<!-- GOAL_COMPLETE -->',
            '<!-- GOAL_COMPLETE -->\n\n',
            '',
            None,
        )
        for text in cases:
            with self.subTest(text=text):
                self.assertIsNone(result_line({'text': text}))


if __name__ == '__main__':
    unittest.main()
