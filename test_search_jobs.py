import json
import os
import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from utils.twitter_api_io_consumer import TwitterApiIOConsumer


def page(post_id, cursor):
    return Mock(status_code=200, json=Mock(return_value={
        "tweets": [{"id": post_id}], "has_next_page": True, "next_cursor": cursor,
    }))


@patch.dict(os.environ, {"TWITTER_API_IO_KEY": "legacy", "BLIPBIRD_API_KEY": "new"}, clear=True)
@patch("faktory.connection")
@patch("requests.get")
class SearchJobs(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name, "out", "posts.ndjson"))

    def enqueue(self, *args):
        argv = ["search_tweets_runner.py", "--query", "news", "--output_filepath", self.path, *args]
        with patch.object(sys, "argv", argv):
            runpy.run_module("search_tweets_runner", run_name="__main__")

    def test_cli_to_worker_to_next_job(self, get, connect):
        queue = connect.return_value.__enter__.return_value.queue
        self.enqueue("--blipbird-pages", "2")
        job = queue.call_args.kwargs["args"]
        self.assertEqual(job, ["news", "Latest", None, self.path, 2])
        worker = TwitterApiIOConsumer()
        get.side_effect = [page("1", "a+/="), page("2", "more")]
        worker.advanced_search(*job)
        next_job = queue.call_args.kwargs["args"]
        self.assertEqual(next_job, ["news", "Latest", "a+/=", self.path, 1])
        worker.advanced_search(*next_job)
        self.assertEqual(queue.call_count, 2)
        self.assertEqual(get.call_args.args[0], "https://api.blipbird.com/twitter/tweet/advanced_search")
        self.assertEqual(get.call_args.kwargs["headers"], {"x-api-key": "new"})
        self.assertEqual(get.call_args.kwargs["params"]["cursor"], "a+/=")
        self.assertFalse(get.call_args.kwargs["allow_redirects"])
        rows = [json.loads(line) for line in Path(self.path).read_text().splitlines()]
        self.assertEqual(rows, [{"id": "1"}, {"id": "2"}])

    def test_old_payload_keeps_its_key_and_stops_on_410(self, get, connect):
        queue = connect.return_value.__enter__.return_value.queue
        self.enqueue()
        args = queue.call_args.kwargs["args"]
        self.assertEqual(len(args), 4)
        get.return_value = Mock(status_code=410)
        TwitterApiIOConsumer().advanced_search(*args)
        self.assertEqual(get.call_args.kwargs["headers"], {"x-api-key": "legacy"})
        self.assertEqual(queue.call_count, 1)
        self.assertFalse(Path(self.path).exists())

    def test_missing_key_and_repeated_cursor(self, get, connect):
        worker = TwitterApiIOConsumer()
        with patch.dict(os.environ, BLIPBIRD_API_KEY=""), self.assertRaises(ValueError):
            worker.advanced_search("news", blipbird_pages=2)
        get.assert_not_called()
        get.return_value = page("1", "same")
        worker.advanced_search("news", "Top", "same", self.path, 2)
        connect.assert_not_called()

    def test_legacy_cursor_is_not_reused(self, get, connect):
        with patch("sys.stderr"), self.assertRaises(SystemExit):
            self.enqueue("--next_cursor", "old", "--blipbird-pages", "1")
        connect.assert_not_called()
        get.assert_not_called()
