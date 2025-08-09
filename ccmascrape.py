#!/usr/bin/env python3
import asyncio
import logging
import os
import signal
import sys
from datetime import datetime, timedelta

import aiohttp
from asyncstdlib.asynctools import any_iter
from asyncstdlib.builtins import iter as async_iter
from tqdm.asyncio import tqdm as async_tqdm, tqdm_asyncio

API_URL = 'https://api.ccma.cat/videos'
API_MEDIA_URL = 'https://api-media.ccma.cat/pvideo/media.jsp'

class OAuth2ClientCredentials:
    def __init__(self, token_url, client_id, client_secret):
        self.token_url = token_url
        self.auth = aiohttp.BasicAuth(client_id, client_secret)
        self.token = None
        self.session = aiohttp.ClientSession()

    async def __aenter__(self):
        await self._invalidate_token()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.session.close()

    async def _invalidate_token(self):
        data = {
            'grant_type': 'client_credentials',
        }
        async with self.session.post(self.token_url, auth=self.auth, data=data) as r:
            token_response = await r.json()
            self.token = token_response['access_token']

    async def request(self, method, url, retry=True, **kwargs):
        headers = kwargs.pop('headers', {})
        headers['Authorization'] = f'Bearer {self.token}'

        async with self.session.request(method, url, headers=headers, **kwargs) as r:
            if r.status == 401 and retry:
                # Token might be expired, refresh and retry once
                await self._invalidate_token()
                return await self.request(method, url, retry=False, **kwargs)
            return await r.text()

async def get_json(url, params, max_retries=5, backoff_factor=0.5):
    for attempt in range(max_retries):
        try:
            async with aiohttp.request('GET', url, params=params) as r:
                r.raise_for_status()
                return await r.json()
        except (aiohttp.ClientError, aiohttp.ClientResponseError, asyncio.TimeoutError) as e:
            logging.warning(f"get_json request failed: {e}. Attempt {attempt + 1} of {max_retries}. Retrying...")
            if attempt + 1 == max_retries:
                raise
            await asyncio.sleep(backoff_factor * (2 ** attempt))

async def retrieve_video(idint):
    return await get_json(API_MEDIA_URL, params={
        'media': 'video',
        'versio': 'vast',
        'idint': idint,
        'profile': 'pc_3cat',
        'format': 'dm'
    })

async def concurrent_map(iterable, func, concurrent):
    tasks = set()
    async def next_completed():
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for completed_task in done:
            tasks.remove(completed_task)
            yield completed_task
    async for item in any_iter(iterable):
        coro = func(item)
        task = asyncio.create_task(coro)
        tasks.add(task)
        if len(tasks) == concurrent:
            # Wait for and yield at least one task
            async for task in next_completed():
                yield task
    # Wait for and yield for any remaining tasks
    while tasks:
        async for task in next_completed():
            yield task

async def retrieve_video_list_batch(params, concurrent, tqdm: tqdm_asyncio=None):
    first_page = await get_json(API_URL, params)
    yield first_page
    total_pages = first_page['resposta']['paginacio']['total_pagines']
    if tqdm is not None:
        tqdm.total = total_pages
        tqdm.refresh()
    async def retrieve_video_list(page):
        return await get_json(API_URL, dict(params, pagina=page))
    async for task in concurrent_map(range(2, total_pages+1), retrieve_video_list, concurrent):
        yield task.result()

async def retrieve_videos_batch(videos, concurrent):
    async for task in concurrent_map(videos, retrieve_video, concurrent):
        yield task

async def submit_video(session, video, upstream_api_url):
    idint = video['informacio']['id']
    r = await session.request('PUT', f'{upstream_api_url}/video/{idint}', json=video)
    if r and 'Unpublished' not in r:
        logging.warning('Error submitting video: %s', r)

async def video_consumer(video_queue: asyncio.Queue, pbar: tqdm_asyncio, concurrent: int, upstream_api_url: str, client_id: str, client_secret: str):
    async with OAuth2ClientCredentials(f'{upstream_api_url}/oauth/token', client_id, client_secret) as session:
        async def submit_video_session(video):
            return await submit_video(session, video, upstream_api_url)
        async for _ in concurrent_map(async_iter(video_queue.get, None), submit_video_session, concurrent):
            pbar.update(1)

async def main():
    # Get variables from environment
    upstream_api_url = os.getenv("UPSTREAM_API_URL")
    client_id = os.getenv("CLIENT_ID")
    client_secret = os.getenv("CLIENT_SECRET")
    scrape_days = os.getenv('SCRAPE_DAYS')

    missing_vars = [name for name, value in {
        "UPSTREAM_API_URL": upstream_api_url,
        "CLIENT_ID": client_id,
        "CLIENT_SECRET": client_secret
    }.items() if not value]

    if missing_vars:
        sys.stderr.write(
            f"Error: Missing required environment variables: {', '.join(missing_vars)}\n"
        )
        sys.exit(1)

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(message)s'
    )
    if scrape_days:
        start = datetime.now() - timedelta(days=int(scrape_days))
        date_range = f"{start.strftime('%d/%m/%Y')}-{datetime.now().strftime('%d/%m/%Y')}"
    else:
        date_range = f"01/01/1970-{datetime.now().strftime('%d/%m/%Y')}"
    logging.info(f"Session started - Scraping {date_range}")
    params = {
        'items_pagina': 100,
        'data_emissio': date_range,
        'ordre': 'data_emissio'
    }
    items = list()
    with async_tqdm(unit=' pages') as pbar:
        async for page in retrieve_video_list_batch(params, 6, pbar):
            pbar.update(1)
            items += page['resposta']['items']['item']

    videos = [item['id'] for item in items]
    queue = asyncio.Queue()
    consumer = asyncio.create_task(video_consumer(queue, async_tqdm(total=len(videos), unit='↑'), 6, upstream_api_url, client_id, client_secret))
    async for video in async_tqdm(retrieve_videos_batch(videos, 6), total=len(videos), unit='↓'):
        try:
            await queue.put(video.result())
        except aiohttp.ClientResponseError as e:
            logging.warning('Could not retrieve information for video: %s', e)
    await queue.put(None)
    await asyncio.gather(consumer)

def signal_handler(loop):
    for task in asyncio.all_tasks(loop=loop):
        task.cancel()

if __name__ == '__main__':
    loop = asyncio.get_event_loop()

    # Setup signal handler
    for signame in {'SIGINT', 'SIGTERM'}:
        loop.add_signal_handler(
            getattr(signal, signame),
            lambda: signal_handler(loop)
        )

    try:
        loop.run_until_complete(main())
    except asyncio.CancelledError:
        pass
    finally:
        loop.close()
