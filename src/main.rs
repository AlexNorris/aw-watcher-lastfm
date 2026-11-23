mod logging;

use aw_client_rust::blocking::AwClient;
use aw_models::Event;
use rapidfuzz::fuzz;
use chrono::{DateTime, TimeDelta, Utc};
use crossbeam_channel::{self, RecvTimeoutError, TryRecvError};
use log::{debug, error, info, warn};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::env;
use std::fs::DirBuilder;
use std::process::exit;
use std::time::{Duration, Instant};
use once_cell::sync::Lazy;
use unicode_normalization::UnicodeNormalization;

static FEAT: Lazy<Regex> = Lazy::new(||
    Regex::new(r"(?i)\s*[\(\[]?\s*(?:feat\.?|ft\.?|featuring)\s+[^\)\]]*[\)\]]?").unwrap()
);

static PARENS: Lazy<Regex> = Lazy::new(||
    Regex::new(r"\s*[\(\[][^\)\]]*[\)\]]").unwrap()
);

static WHITESPACE: Lazy<Regex> = Lazy::new(||
    Regex::new(r"\s+").unwrap()
);

#[derive(Deserialize, Debug)]
struct TextValue {
    #[serde(rename = "#text")]
    text: String,
    #[serde(default)]
    mbid: Option<String>,
}

#[derive(Deserialize, Debug)]
struct TrackAttr {
    nowplaying: Option<String>,
}

#[derive(Deserialize, Debug)]
struct TrackDate {
    uts: String,
}

#[derive(Deserialize, Debug)]
struct Track {
    name: String,
    artist: TextValue,
    album: TextValue,
    #[serde(default)]
    mbid: Option<String>,
    #[serde(rename = "@attr")]
    attr: Option<TrackAttr>,
    date: Option<TrackDate>,
}

#[derive(Deserialize, Debug)]
struct RecentTracksAttr {
    #[serde(rename = "totalPages")]
    total_pages: String,
}

#[derive(Deserialize, Debug)]
struct RecentTracks {
    track: Vec<Track>,
    #[serde(rename = "@attr")]
    attr: Option<RecentTracksAttr>,
}

#[derive(Deserialize, Debug)]
struct GetRecentTracksResponse {
    recenttracks: Option<RecentTracks>,
    error: Option<u64>,
    message: Option<String>,
}

fn parse_time_string(time_str: &str) -> Option<TimeDelta> {
    if time_str.is_empty() {
        return None;
    }
    let (amount_str, unit) = time_str.split_at(time_str.len() - 1);
    if amount_str.is_empty() || !amount_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let amount: i64 = amount_str.parse().ok()?;
    match unit {
        "d" => Some(TimeDelta::days(amount)),
        "h" => Some(TimeDelta::hours(amount)),
        "m" => Some(TimeDelta::minutes(amount)),
        _ => None,
    }
}

fn format_ms(ms: u64) -> String {
    let total_seconds = ms / 1000;
    let minutes = total_seconds / 60;
    let seconds = total_seconds % 60;

    format!("{minutes}:{seconds:02}")
}

pub fn normalize_track(s: &str) -> String {
    let s: String = s.nfc().collect();
    let s = FEAT.replace_all(&s, "");
    let s = PARENS.replace_all(&s, "");
    WHITESPACE.replace_all(s.trim(), " ").to_lowercase()
}

pub fn normalize_artist(s: &str) -> String {
    let s: String = s.nfc().collect();
    let s = FEAT.replace_all(&s, "");
    let s = s.replace(" & ", " and ");
    if let Some(caps) = Regex::new(r"(?i)^(.*),\s*the$").unwrap().captures(&s) {
        return format!("the {}", caps[1].trim()).to_lowercase();
    }
    WHITESPACE.replace_all(s.trim(), " ").to_lowercase()
}

pub fn normalize_album(s: &str) -> String {
    let s: String = s.nfc().collect();
    let s = PARENS.replace_all(&s, "");
    WHITESPACE.replace_all(s.trim(), " ").to_lowercase()
}

fn sync_historical_data(
    client: &reqwest::blocking::Client,
    aw_client: &AwClient,
    username: &str,
    apikey: &str,
    from_time: TimeDelta,
) -> Result<(), Box<dyn std::error::Error>> {
    let from = Utc::now() - from_time;

    // Events already in the bucket for this range, so re-syncing an
    // overlapping range doesn't insert the same scrobbles twice
    let existing: HashSet<(DateTime<Utc>, Value, Value)> = aw_client
        .get_events("aw-watcher-lastfm", Some(from), None, None)?
        .into_iter()
        .map(|e| {
            let title = e.data.get("title").cloned().unwrap_or(Value::Null);
            let artist = e.data.get("artist").cloned().unwrap_or(Value::Null);
            (e.timestamp, title, artist)
        })
        .collect();
    let mut events = Vec::new();
    let mut page = 1;
    loop {
        let url = format!(
            "https://ws.audioscrobbler.com/2.0/?method=user.getrecenttracks&user={}&api_key={}&format=json&limit=200&from={}&page={}",
            username,
            apikey,
            from.timestamp(),
            page
        );

        // The URL carries the api key; strip it so it can't reach the logs
        let response = client
            .get(&url)
            .send()
            .and_then(|r| r.error_for_status())
            .map_err(|e| e.without_url())?;
        let res: GetRecentTracksResponse = response.json().map_err(|e| e.without_url())?;

        if let Some(err) = res.error {
            let msg = res.message.as_deref().unwrap_or("unknown error");
            return Err(format!("last.fm API error (code {}): {}", err, msg).into());
        }

        let Some(recenttracks) = res.recenttracks else {
            break;
        };
        let total_pages = recenttracks
            .attr
            .as_ref()
            .and_then(|a| a.total_pages.parse::<u32>().ok())
            .unwrap_or(1);
        debug!(
            "Fetched page {}/{} ({} tracks)",
            page,
            total_pages,
            recenttracks.track.len()
        );

        for track in recenttracks.track {
            // The now-playing track has no date; the real-time loop handles it
            let Some(timestamp) = track
                .date
                .and_then(|d| d.uts.parse::<i64>().ok())
                .and_then(|uts| DateTime::<Utc>::from_timestamp(uts, 0))
            else {
                continue;
            };

            let title = Value::from(track.name);
            let artist = Value::from(track.artist.text);
            if existing.contains(&(timestamp, title.clone(), artist.clone())) {
                continue;
            }

            let mbid = track.mbid.as_deref().unwrap_or("");
            let album_mbid = track.album.mbid.as_deref().unwrap_or("");
            let normalized_artist = normalize_artist(artist.as_str().unwrap_or(""));
            let normalized_track = normalize_track(title.as_str().unwrap_or(""));
            let normalized_album = normalize_album(track.album.text.as_str());

            debug!("Processing: {} - {}", normalized_artist, normalized_track);
            let duration = track_duration(
                client,
                apikey,
                mbid,
                &normalized_artist,
                &normalized_track,
                &normalized_album,
                album_mbid,
            )
            .map(TimeDelta::milliseconds)
            .unwrap_or_else(|| {
                debug!(
                    "Using 30s fallback for: {} - {}",
                    normalized_artist, normalized_track
                );
                TimeDelta::seconds(30)
            });

            let mut event_data: Map<String, Value> = Map::new();
            event_data.insert("title".to_string(), title);
            event_data.insert("artist".to_string(), artist);
            event_data.insert("album".to_string(), Value::from(track.album.text));

            events.push(Event {
                id: None,
                timestamp,
                duration,
                data: event_data,
            });
        }

        if page >= total_pages {
            break;
        }
        page += 1;
    }

    // Pages come newest first; insert in chronological order
    events.sort_by_key(|e| e.timestamp);
    debug!("Syncing {} historical tracks...", events.len());

    if !events.is_empty() {
        aw_client.insert_events("aw-watcher-lastfm", events)?;
    }
    debug!("Historical sync completed!");

    Ok(())
}

fn track_duration(
    client: &reqwest::blocking::Client,
    apikey: &str,
    mbid: &str,
    artist: &str,
    track_name: &str,
    album_name: &str,
    album_mbid: &str,
) -> Option<i64> {
    

    // Try with lastfm first
    if !mbid.is_empty() {
        debug!("Attempting to fetch duration from Last.fm using mbid: {}", mbid);
        let url = format!(
            "https://ws.audioscrobbler.com/2.0/?method=track.getInfo&mbid={}&api_key={}&format=json",
            mbid, apikey
        );

        if let Ok(duration) = get_duration_from_lastfm(client, &url) {
            if duration > 0 {
                debug!("Got duration {} ms from Last.fm (mbid)", format_ms(duration as u64));
                return Some(duration);
            }
        }else {
            debug!("Failed to get duration from Last.fm using mbid");
        }
    }
    // Fallback to artist + track name on Last.fm
    if !artist.is_empty() && !track_name.is_empty() {
        debug!(
            "Attempting to fetch duration from Last.fm using artist+track: {} - {}",
            artist, track_name
        );
        let url = format!(
            "https://ws.audioscrobbler.com/2.0/?method=track.getInfo&artist={}&track={}&api_key={}&format=json",
            urlencoding::encode(artist),
            urlencoding::encode(track_name),
            apikey
        );

        if let Ok(duration) = get_duration_from_lastfm(client, &url) {
            if duration > 0 {
                debug!("Got duration {} ms from Last.fm (artist+track)", format_ms(duration as u64));
                return Some(duration);
            }
        }else {
            debug!("Failed to get duration from Last.fm using artist+track");
        }
    }
    debug!(
            "Track wasn't found on Last.fm\nAttempting to fetch duration for:\nartist: {}\ntrack: {}\nalbum: {}\nalbum_mbid: {}\nmbid: {}",
            artist, track_name, album_name, album_mbid, mbid
        );
    // Final fallback to MusicBrainz API with fuzzy search
    if !artist.is_empty() && !track_name.is_empty() {
        debug!(
            "Attempting to fetch duration from MusicBrainz using:\nartist: {}\ntrack: {}\nalbum: {}\nalbum_mbid: {}\nmbid: {}",
            artist, track_name, album_name, album_mbid, mbid
        );
        if let Some(duration) = get_duration_from_musicbrainz(
            client, artist, track_name, album_name, album_mbid,
        ) {
            if duration > 0 {
                debug!("Got duration {} ms from MusicBrainz", format_ms(duration as u64));
                return Some(duration);
            }
        }
    }

    info!(
        "No duration found using 30s fallback for.\nartist: {}\ntrack: {}\nalbum: {}\nalbum_mbid: {}\nmbid: {}",
            artist, track_name, album_name, album_mbid, mbid
        );
    None
}

fn get_duration_from_lastfm(client: &reqwest::blocking::Client, url: &str) -> Result<i64, Box<dyn std::error::Error>> {
    debug!("Fetching track info from Last.fm API");
    let response = client.get(url).send()?.error_for_status()?;
    let json: Value = response.json()?;

    if let Some(duration_str) = json["track"]["duration"].as_str() {
        let duration = duration_str.parse::<i64>()?;
        debug!("Got duration {} ms from Last.fm", format_ms(duration as u64));
        Ok(duration)
    } else {
        debug!("Duration field not found in Last.fm response");
        Err("Duration not found in response".into())
    }
}

fn get_duration_from_musicbrainz(
    client: &reqwest::blocking::Client,
    artist: &str,
    track_name: &str,
    album_name: &str,
    album_mbid: &str,
) -> Option<i64> {
    //Strategy 1: We've got the album_mbid, so we can do a very specific search with artist + track + album
    if !album_mbid.is_empty() {
        debug!("MusicBrainz search strategy 0: Exact match with album mbid");
        //if let Some(duration) = search_musicbrainz_album_mbid(client, album_mbid, artist, track_name) {
        //    debug!("Found match with strategy 0 (album mbid)");
        //    return Some(duration);
        //}
        let query = format!(
            "reid:\"{}\" AND recording:\"{}\"",
            album_mbid, track_name
        );
        if let Some(duration) = search_musicbrainz(client, &query, artist, track_name) {
            info!("Found match with strategy 0");
            return Some(duration);
        }
    }
    //Strategy 1: Exact match with artist + track name (most common case)
    if !artist.is_empty() && !track_name.is_empty() {
        debug!("MusicBrainz search strategy 1: Exact match with artistname + recording");
        let query = format!(
            "artist:\"{}\" AND recording:\"{}\"",
            artist, track_name
        );
        if let Some(duration) = search_musicbrainz(client, &query, artist, track_name) {
            debug!("Found match with strategy 1");
            return Some(duration);
        }
    }

    // Strategy 2: Add album constraint if available
    if !artist.is_empty() && !track_name.is_empty() && !album_name.is_empty() {
        debug!("MusicBrainz search strategy 2: Exact match with artistname + recording + album");
        let query = format!(
            "artist:\"{}\" AND recording:\"{}\" AND release:\"{}\"",
            artist, track_name, album_name
        );
        if let Some(duration) = search_musicbrainz(client, &query, artist, track_name) {
            debug!("Found match with strategy 2");
            return Some(duration);
        }
    }

    // Strategy 3: Without quotes (more forgiving)
    if !artist.is_empty() && !track_name.is_empty() {
        debug!("MusicBrainz search strategy 3: Unquoted artistname + recording");
        let query = format!("artist:{} AND recording:{}", artist, track_name);
        if let Some(duration) = search_musicbrainz(client, &query, artist, track_name) {
            debug!("Found match with strategy 3");
            return Some(duration);
        }
    }

    // Strategy 4: Using dismax for more forgiving/simpler search
    if !artist.is_empty() && !track_name.is_empty() {
        debug!("MusicBrainz search strategy 4: Using dismax parameter");
        let query = format!("{} {}", artist, track_name);
        if let Some(duration) = search_musicbrainz_dismax(client, &query, artist, track_name) {
            debug!("Found match with strategy 4 (dismax)");
            return Some(duration);
        }
    }

    // Strategy 5: Try just the track name as a last resort
    if !track_name.is_empty() {
        debug!("MusicBrainz search strategy 5: Track name only");
        let query = format!("recording:\"{}\"", track_name);
        if let Some(duration) = search_musicbrainz(client, &query, artist, track_name) {
            debug!("Found match with strategy 5");
            return Some(duration);
        }
    }

    debug!("No MusicBrainz match found after all search strategies");
    None
}

fn search_musicbrainz_album_mbid(client: &reqwest::blocking::Client, album_mbid: &str, artist: &str, track_name: &str) -> Option<i64> {
    let url = format!(
        "https://musicbrainz.org/ws/2/release/{}?inc=recordings+artist-credits&fmt=json",
        album_mbid
    );

    debug!("MusicBrainz search query with album mbid: {}", album_mbid);
    parse_musicbrainz_response(client, &url, artist, track_name)
}

fn search_musicbrainz(client: &reqwest::blocking::Client, query: &str, artist: &str, track_name: &str) -> Option<i64> {
    let url = format!(
        "https://musicbrainz.org/ws/2/recording?query={}&fmt=json&limit=15",
        urlencoding::encode(query)
    );

    debug!("MusicBrainz with album mbid failed using search query: {}", query);
    parse_musicbrainz_response(client, &url, artist, track_name)
}

fn search_musicbrainz_dismax(client: &reqwest::blocking::Client, query: &str, artist: &str, track_name: &str) -> Option<i64> {
    let url = format!(
        "https://musicbrainz.org/ws/2/recording?query={}&fmt=json&limit=15&dismax=true",
        urlencoding::encode(query)
    );

    debug!("MusicBrainz regular search failed using dismax query: {}", query);
    parse_musicbrainz_response(client, &url, artist, track_name)
}

fn parse_musicbrainz_response(
    client: &reqwest::blocking::Client,
    url: &str,
    artist: &str,
    track_name: &str,
) -> Option<i64> {
    let json: Value = match client.get(url).send() {
        Ok(r) => match r.error_for_status() {
            Ok(r) => match r.json() {
                Ok(j) => j,
                Err(e) => { info!("JSON parse error: {}", e); return None; }
            },
            Err(e) => { info!("HTTP error: {}", e); return None; }
        },
        Err(e) => { info!("Connection error: {}", e); return None; }
    };

    let recordings = match json["recordings"].as_array()
    .or_else(|| json["media"][0]["tracks"].as_array()) {
        Some(r) => r,
        None => { info!("No recordings in response"); return None; }
    };

    debug!("MusicBrainz returned {} recording(s) for \nurl: {}", recordings.len(), url);

    for (idx, recording) in recordings.iter().enumerate() {
        let r_title = normalize_track(recording["title"].as_str().unwrap_or(""));
        let r_length = recording["length"].as_i64().unwrap_or(0);
        let empty = vec![];
        let credits = recording["artist-credit"].as_array().unwrap_or(&empty);
        let r_artist = normalize_artist(&(credits
            .iter()
            .filter_map(|ac| ac["name"].as_str())
            .collect::<Vec<_>>()
            .join(" ")));
        let r_album = recording["releases"]
            .as_array()
            .and_then(|releases| releases.get(0))
            .and_then(|release| release["title"].as_str())
            .unwrap_or(json["title"].as_str().unwrap_or(""));
        let title_score = fuzz::ratio(r_title.chars(), track_name.chars());
        let artist_score = fuzz::ratio(r_artist.chars(), normalize_track(artist).chars());

        debug!(
            "Comparing response #{}:\n{} - {} | {} - {}\nscored artist={} and title={}",
            idx + 1,
            r_artist,
            r_title,
            artist,
            track_name,
            artist_score,
            title_score
        );
        let artist_ok = artist.is_empty() || artist_score >= 0.8;
        if title_score >= 0.5 && artist_ok && r_length > 0 {
            info!("Accepted: '{}' from album '{}' duration={}", r_title, r_album, format_ms(r_length as u64));
            return Some(r_length);
        }
    }

    debug!("No qualifying match found in MusicBrainz response");
    None
}

fn run_loop(
    client: reqwest::blocking::Client,
    url: String,
    aw_client: AwClient,
    bucket_id: &str,
    polling_time: TimeDelta,
    polling_interval: u64,
) {
    let interval_duration = Duration::from_secs(polling_interval);
    let (tx, rx) = crossbeam_channel::unbounded();

    // Set up signal handler for graceful shutdown
    ctrlc::set_handler(move || {
        info!("Received interrupt signal, shutting down gracefully...");
        let _ = tx.send(());
    })
    .expect("Error setting Ctrl+C handler");

    loop {
        let start_time = Instant::now();

        handle_lastfm_update(
            &client,
            &url,
            &aw_client,
            &bucket_id,
            polling_time,
            polling_interval,
        );

        let elapsed = start_time.elapsed();

        // Only sleep if we haven't already exceeded the interval
        if elapsed < interval_duration {
            let sleep_duration = interval_duration - elapsed;

            // Use channel to wait for either timeout or shutdown signal
            match rx.recv_timeout(sleep_duration) {
                Ok(()) => {
                    // Received shutdown signal
                    break;
                }
                Err(RecvTimeoutError::Timeout) => {
                    // Normal timeout, continue loop
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    // Channel disconnected, should not happen but break anyway
                    break;
                }
            }
        } else {
            // Check for shutdown signal without blocking
            match rx.try_recv() {
                Ok(()) => break,
                Err(TryRecvError::Empty) => continue,
                Err(TryRecvError::Disconnected) => break,
            }
        }
    }

    info!("Shutdown complete.");
}

fn handle_lastfm_update(
    client: &reqwest::blocking::Client,
    url: &str,
    aw_client: &AwClient,
    bucket_id: &str,
    polling_time: TimeDelta,
    polling_interval: u64,
) {
    let response = client.get(url).send();
    let res: GetRecentTracksResponse = match response {
        Ok(response) => match response.json() {
            Ok(json) => json,
            Err(e) => {
                error!("Error parsing json: {}", e.without_url());
                return;
            }
        },
        Err(_) => {
            warn!("Error connecting to last.fm");
            return;
        }
    };

    if let Some(err) = res.error {
        let msg = res.message.as_deref().unwrap_or("unknown error");
        error!("last.fm API error (code {}): {}", err, msg);
        return;
    }

    let track = match res.recenttracks.as_ref().and_then(|rt| rt.track.first()) {
        Some(t) => t,
        None => {
            debug!("No song is currently playing (empty track list)");
            return;
        }
    };

    let now_playing = track.attr.as_ref().and_then(|a| a.nowplaying.as_deref()) == Some("true");
    if !now_playing {
        debug!("No song is currently playing");
        return;
    }

    let mut event_data: Map<String, Value> = Map::new();
    debug!("Track: {} - {}", track.name, track.artist.text);

    event_data.insert("title".to_string(), Value::from(track.name.clone()));
    event_data.insert("artist".to_string(), Value::from(track.artist.text.clone()));
    event_data.insert("album".to_string(), Value::from(track.album.text.clone()));

    let event = Event {
        id: None,
        timestamp: Utc::now(),
        duration: polling_time,
        data: event_data,
    };

    aw_client
        .heartbeat(&bucket_id, &event, polling_interval as f64)
        .unwrap_or_else(|e| {
            warn!("Error sending heartbeat: {:?}", e);
        });
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut port: u16 = 5600;
    let mut sync_duration: Option<TimeDelta> = None;
    let mut testing = false;
    let mut verbose = false;

    let mut idx = 1;
    while idx < args.len() {
        match args[idx].as_str() {
            "--port" => {
                if idx + 1 < args.len() {
                    port = args[idx + 1].parse().expect("Invalid port number");
                    idx += 2;
                } else {
                    panic!("--port requires a value");
                }
            }
            "--testing" => {
                testing = true;
                port = 5699;
                idx += 1;
            }
            "--verbose" => {
                verbose = true;
                idx += 1;
            }
            "--sync" => {
                if idx + 1 < args.len() {
                    sync_duration = Some(
                        parse_time_string(&args[idx + 1])
                            .expect("Invalid sync duration format. Use format: 7d, 24h, or 30m"),
                    );
                    idx += 2;
                } else {
                    panic!("--sync requires a duration value (e.g., 7d, 24h, 30m)");
                }
            }
            "--help" => {
                println!("Usage: aw-watcher-lastfm [--testing] [--verbose] [--port PORT] [--sync DURATION] [--help]");
                println!("\nOptions:");
                println!("  --testing         Use testing port (5699) and enable debug logging");
                println!("  --verbose         Enable verbose logging");
                println!("  --port PORT       Specify custom port");
                println!("  --sync DURATION   Sync historical data (format: 7d, 24h, 30m)");
                println!("  --help            Show this help message");
                return;
            }
            _ => {
                println!("Unknown argument: {}", args[idx]);
                idx += 1;
            }
        }
    }

    // Setup logging using ActivityWatch conventions
    logging::setup_logger("aw-watcher-lastfm", testing, verbose).expect("Failed to setup logging");

    if testing {
        info!("Running in testing mode");
    } else {
        info!("Starting aw-watcher-lastfm");
    }

    let config_path = logging::get_config_path().expect("Unable to get config path");

    if !config_path.exists() {
        let config_dir = config_path
            .parent()
            .expect("Unable to get config directory");
        if !config_dir.exists() {
            DirBuilder::new()
                .recursive(true)
                .create(config_dir)
                .expect("Unable to create directory");
        }
        std::fs::write(
            &config_path,
            b"username: your_username\napikey: your-api-key\npolling_interval: 10",
        )
        .expect("Unable to write to file");
        panic!("Please set your api key and username at {:?}", config_path);
    }

    let contents = std::fs::read_to_string(&config_path).expect("Unable to read file");

    let yaml: Value =
        serde_yaml::from_str(&contents).expect("Unable to parse yaml from config file");
    let apikey = yaml["apikey"]
        .as_str()
        .expect("Unable to get api key from config file")
        .to_string();
    let username = yaml["username"]
        .as_str()
        .expect("Unable to get username from config file")
        .to_string();
    let polling_interval = yaml["polling_interval"].as_u64().unwrap_or(10);
    if polling_interval < 3 {
        // for rate limiting, recommend at least 10 seconds but 3 will work
        panic!("Polling interval must be at least 3 seconds");
    }

    if username == "your_username" || username.is_empty() {
        panic!("Please set your username at {:?}", config_path);
    }

    if apikey == "your-api-key" || apikey.is_empty() {
        panic!("Please set your api key at {:?}", config_path);
    }

    let url = format!("https://ws.audioscrobbler.com/2.0/?method=user.getrecenttracks&user={}&api_key={}&format=json&limit=1", username, apikey);

    let aw_config = aw_server::config::create_config(testing);
    let server_api_key = aw_config.auth.api_key;
    match &server_api_key {
        Some(_) => info!("Loaded API key from aw-server-rust config"),
        None => warn!("No API key found in aw-server-rust config, proceeding unauthenticated"),
    }
    let aw_client =
        AwClient::new_with_api_key("localhost", port, "aw-watcher-lastfm", server_api_key).unwrap();
    let bucket_id = format!("aw-watcher-lastfm_{}", aw_client.hostname);

    let mut attempts = 0;
    let max_attempts = 5;
    let mut delay = std::time::Duration::from_millis(100);

    while attempts < max_attempts {
        attempts += 1;
        match aw_client.create_bucket_simple(&bucket_id, "currently-playing") {
            Ok(_) => {
                info!("Successfully created bucket on attempt {}", attempts);
                break;
            }
            Err(e) => {
                debug!("Failed to create bucket (attempt {}): {}", attempts, e);
                if attempts >= max_attempts {
                    error!("Failed to create bucket after {} attempts", max_attempts);
                    exit(1);
                }
                std::thread::sleep(delay);
                delay *= 2;
            }
        }
    }

    let polling_time = TimeDelta::seconds(polling_interval as i64);

    let client = reqwest::blocking::ClientBuilder::new()
        .timeout(Duration::from_secs(5))
        .user_agent(concat!("aw-watcher-lastfm/", env!("CARGO_PKG_VERSION")))
        .build()
        .unwrap();

    // Handle historical sync if requested
    if let Some(duration) = sync_duration {
        info!("Starting historical sync...");
        match sync_historical_data(
            &client, &aw_client, &username, &apikey, duration,
        ) {
            Ok(_) => info!("Historical sync completed successfully"),
            Err(e) => warn!("Error during historical sync: {:?}", e),
        }
        info!("Starting real-time tracking...");
    }

    run_loop(
        client,
        url,
        aw_client,
        &bucket_id,
        polling_time,
        polling_interval,
    );
}