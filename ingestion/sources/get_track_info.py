import os
from time import monotonic, sleep

import requests
from dotenv import load_dotenv


# Rate limiting. Spotify answers 429 with a Retry-After header (seconds). Short waits are
# sleeps and retries; a long wait (Development Mode apps can be told to wait hours) stops the
# run with RateLimited so the caller can save its progress and report when to try again.
MAX_RETRY_WAIT = int(os.getenv("API_MAX_RETRY_WAIT_SECONDS", "120"))
MAX_ATTEMPTS = 5
SPOTIFY_REQUEST_INTERVAL = float(os.getenv("SPOTIFY_REQUEST_INTERVAL_SECONDS", "0.2"))
_last_spotify_request = 0.0


class RateLimited(Exception):
    """The API asked us to wait longer than MAX_RETRY_WAIT seconds."""

    def __init__(self, api, retry_after):
        self.api = api
        self.retry_after = retry_after
        minutes = retry_after / 60
        super().__init__(
            f"{api} rate limit: it asks to wait {retry_after:,} s (about {minutes:,.0f} min) "
            "before the next request"
        )


def _get(api, url, **kwargs):
    """GET with retries: waits out short 429 rate limits and 5xx errors, raises RateLimited
    for long ones, and raises requests.HTTPError for anything else."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        response = requests.get(url, timeout=10, **kwargs)
        if response.status_code == 429:
            try:
                wait = int(response.headers.get("Retry-After", "5"))
            except ValueError:
                wait = 5
            if wait > MAX_RETRY_WAIT:
                raise RateLimited(api, wait)
        elif response.status_code >= 500:
            wait = 2 ** attempt
        else:
            response.raise_for_status()
            return response.json()
        if attempt == MAX_ATTEMPTS:
            response.raise_for_status()
        print(f"{api}: HTTP {response.status_code}, waiting {wait} s (attempt {attempt})", flush=True)
        sleep(wait + 1)
    raise AssertionError("unreachable")


def _pace_spotify():
    """Space Spotify Web API calls out so long runs stay under its rolling rate limit."""
    global _last_spotify_request
    wait = _last_spotify_request + SPOTIFY_REQUEST_INTERVAL - monotonic()
    if wait > 0:
        sleep(wait)
    _last_spotify_request = monotonic()


def spotify_token_provider():
    """Return a callable that supplies an access token and renews app tokens."""
    client_id = os.getenv("SPOTIFY_CLIENT_ID")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET")
    if not client_id and not client_secret:
        token = os.getenv("SPOTIFY_ACCESS_TOKEN")
        if token:
            return lambda: token
    if not client_id or not client_secret:
        raise ValueError(
            "Set SPOTIFY_CLIENT_ID and SPOTIFY_CLIENT_SECRET, or set SPOTIFY_ACCESS_TOKEN"
        )

    token = None
    refresh_at = 0

    def get_token():
        nonlocal token, refresh_at
        if token is None or monotonic() >= refresh_at:
            response = requests.post(
                "https://accounts.spotify.com/api/token",
                auth=(client_id, client_secret),
                data={"grant_type": "client_credentials"},
                timeout=10,
            )
            response.raise_for_status()
            payload = response.json()
            token = payload["access_token"]
            refresh_at = monotonic() + max(0, payload["expires_in"] - 30)
        return token

    return get_token


def get_track_info(token, track_id, market=None):
    """
    Fetches the Spotify track information for a given track ID using the provided bearer token.
    
    Args:
        token (str): The bearer token for authentication.
        track_id (str): The Spotify track ID.
        market (str or None): Optional ISO country code for catalog availability.
    """

    _pace_spotify()
    return _get(
        "Spotify Web API",
        f"https://api.spotify.com/v1/tracks/{track_id}",
        headers={"Authorization": f"Bearer {token}"},
        params={"market": market} if market else None,
    )

def get_audio_features(track_id):
    """
    Fetches audio features from the ReccoBeats API.

    Args:
        track_id (str): The Spotify track ID.
    """
    return _get(
        "ReccoBeats",
        "https://api.reccobeats.com/v1/audio-features",
        params={"ids": track_id},
        headers={"Accept": "application/json"},
    )


if __name__ == "__main__":
    load_dotenv()  # Load environment variables from .env file
    token = os.getenv("BEARER_TOKEN")
    track_id = "2sFepQNyl1WjpROruP8bJ0"  # Example track ID
    track_info = get_track_info(token, track_id)
    print(track_info)

    audio_features = get_audio_features(track_id)
    print(audio_features)
