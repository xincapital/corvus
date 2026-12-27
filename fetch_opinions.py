import re
import random
import isodate
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from googleapiclient.discovery import build

import config


def _youtube_client():
    return build('youtube', 'v3', developerKey=random.choice(config.YOUTUBE_DATA_API_KEYS))


def _resolve_channel_id(youtube, channel_url: str) -> Optional[str]:
    handle_match = re.search(r'@([\w.-]+)', channel_url)
    if handle_match:
        handle = handle_match.group(1)
        resp = youtube.channels().list(part='id', forHandle=handle).execute()
        items = resp.get('items', [])
        if items:
            return items[0]['id']

    id_match = re.search(r'/channel/(UC[\w-]+)', channel_url)
    if id_match:
        return id_match.group(1)

    user_match = re.search(r'/user/([\w-]+)', channel_url)
    if user_match:
        resp = youtube.channels().list(part='id', forUsername=user_match.group(1)).execute()
        items = resp.get('items', [])
        if items:
            return items[0]['id']

    return None


def get_video_metadata(video_id: str) -> Optional[Dict[str, Any]]:
    """Fetch metadata for a single video by ID.

    Returns a candidate dict shaped like enqueue_jobs._ensure_video_in_db
    expects, or None when the video does not exist / is not accessible.
    """
    youtube = _youtube_client()
    resp = youtube.videos().list(
        part='snippet,contentDetails,statistics',
        id=video_id,
    ).execute()
    items = resp.get('items', [])
    if not items:
        return None

    v = items[0]
    snippet = v.get('snippet', {})
    channel_id = snippet.get('channelId', '')

    channel_thumbnail_url = None
    if channel_id:
        try:
            ch_resp = youtube.channels().list(part='snippet', id=channel_id).execute()
            ch_items = ch_resp.get('items', [])
            if ch_items:
                thumbs = ch_items[0].get('snippet', {}).get('thumbnails', {})
                channel_thumbnail_url = (thumbs.get('high') or thumbs.get('default') or {}).get('url')
        except Exception as e:
            print(f"Channel thumbnail lookup failed for {channel_id}: {e}")

    return {
        'id': video_id,
        'title': snippet.get('title', ''),
        'description': snippet.get('description', ''),
        'channelId': channel_id,
        'channelTitle': snippet.get('channelTitle', ''),
        'publishedAt': snippet.get('publishedAt', ''),
        'duration': v.get('contentDetails', {}).get('duration', 'PT0S'),
        'viewCount': v.get('statistics', {}).get('viewCount', '0'),
        'thumbnailUrl': channel_thumbnail_url,
    }


def get_videos_from_channel(
    channel_url: str,
    last_fetched: Optional[str],
) -> List[Dict[str, Any]]:
    videos = []

    try:
        youtube = _youtube_client()

        channel_id = _resolve_channel_id(youtube, channel_url)
        if not channel_id:
            print(f"Could not resolve channel ID for: {channel_url}")
            return videos

        uploads_playlist_id = 'UU' + channel_id[2:]

        page_token = None
        collected_ids = []
        if last_fetched:
            cutoff = datetime.fromisoformat(last_fetched)
            if cutoff.tzinfo is None:
                cutoff = cutoff.replace(tzinfo=timezone.utc)
        else:
            cutoff = None
        stop_paging = False

        while not stop_paging:
            req = youtube.playlistItems().list(
                part='contentDetails,snippet',
                playlistId=uploads_playlist_id,
                maxResults=50,
                pageToken=page_token
            )
            resp = req.execute()

            for item in resp.get('items', []):
                snippet = item['snippet']
                video_id = item['contentDetails']['videoId']
                published_str = snippet.get('publishedAt', '')

                if not published_str:
                    if not last_fetched:
                        collected_ids.append((video_id, datetime.now(timezone.utc)))
                    continue

                published_at = datetime.fromisoformat(published_str.replace('Z', '+00:00'))

                if cutoff and published_at <= cutoff:
                    stop_paging = True
                    break

                collected_ids.append((video_id, published_at))

            page_token = resp.get('nextPageToken')
            if not page_token:
                break

            if not last_fetched:
                break

        if not collected_ids:
            return videos

        for batch_start in range(0, len(collected_ids), 50):
            batch = collected_ids[batch_start:batch_start + 50]
            ids_str = ','.join(vid_id for vid_id, _ in batch)
            vid_resp = youtube.videos().list(
                part='contentDetails,snippet,statistics',
                id=ids_str
            ).execute()

            meta = {v['id']: v for v in vid_resp.get('items', [])}

            for video_id, published_at in batch:
                v = meta.get(video_id)
                if not v:
                    continue

                duration_iso = v['contentDetails'].get('duration', 'PT0S')
                duration_s = int(isodate.parse_duration(duration_iso).total_seconds())

                if duration_s == 0:
                    continue

                if duration_s < 600:
                    continue

                url = f"https://www.youtube.com/watch?v={video_id}"
                videos.append({
                    'video_id': video_id,
                    'title': v['snippet']['title'],
                    'duration': duration_s,
                    'published_at': published_at.isoformat(),
                    'url': url,
                    'description': v['snippet'].get('description', ''),
                    'view_count': int(v.get('statistics', {}).get('viewCount', 0) or 0),
                })

                if not last_fetched:
                    print(f"Found first video for new channel: {v['snippet']['title'][:50]}")
                    return videos

        return videos

    except Exception as e:
        print(f"Error fetching videos: {e}")
        return videos
