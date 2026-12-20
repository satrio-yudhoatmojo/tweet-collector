import logging
import os

import ndjson
import requests

from utils import twitter_api_io_producer
from helpers.scheduler import Scheduler


class TwitterApiIOConsumer:
    BASE_URL = 'https://api.twitterapi.io/twitter'

    def __init__(self):
        self.api_key = os.getenv("TWITTER_API_IO_KEY") 
        self.headers = {'x-api-key': self.api_key}
        self.twitter_api_io_producer = twitter_api_io_producer.TwitterApiIOProducer()
        self.logger = logging.getLogger(__name__)


    def advanced_search(self, query: str, query_type: str = 'Latest', next_cursor: str = None, output_filepath: str = "output/search_results.ndjson", blipbird_pages=None):
        if blipbird_pages is not None:
            key = os.getenv("BLIPBIRD_API_KEY", "").strip()
            if blipbird_pages < 1 or not key:
                raise ValueError("A positive page limit and BLIPBIRD_API_KEY are required")
            headers = {"x-api-key": key}
            url = "https://api.blipbird.com/twitter/tweet/advanced_search"
        else:
            headers = self.headers
            url = f"{self.BASE_URL}/tweet/advanced_search"

        params = {
            'query': query,
            'queryType': query_type,
        }
        if next_cursor:
            params['cursor'] = next_cursor

        try:
            response = requests.get(url, headers=headers, params=params, timeout=30, allow_redirects=False)
            response.raise_for_status()

            if response.status_code == 200:
                self.logger.info('Advanced search successful.')

                response_data = response.json()
                tweets = response_data.get("tweets")
                if response_data.get("status") == "error" or not isinstance(tweets, list):
                    self.logger.error("Invalid search response")
                    return
                self._save_search_results_ndjson(tweets, output_filepath)

                cursor = response_data.get("next_cursor")
                if not cursor or cursor == next_cursor or not response_data.get("has_next_page", True):
                    return
                if blipbird_pages == 1:
                    return
                self.twitter_api_io_producer.enqueue_search_job(
                    query=query, query_type=query_type, next_cursor=cursor,
                    start_time=Scheduler.get_scheduled_time(1), output_filepath=output_filepath,
                    blipbird_pages=None if blipbird_pages is None else blipbird_pages - 1,
                )
            else:
                self.logger.error(f'Advanced search failed with status code: {response.status_code}')
        
        except requests.RequestException as e:
            self.logger.error(f'Error during advanced search: {e}')


    def _save_search_results_ndjson(self, data, file_path: str):
        self.logger.info(f'Saving search results to {file_path}')

        os.makedirs(os.path.dirname(file_path) or ".", exist_ok=True)
        with open(file_path, "a", encoding="utf-8") as f:
            writer = ndjson.writer(f, ensure_ascii=False)
            for item in data:
                writer.writerow(item)

        self.logger.info(f'Search results saved to {file_path}')